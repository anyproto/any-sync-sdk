package status

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/space"
)

type recorder struct {
	mu     sync.Mutex
	runs   []Job
	events []string // "job.id done" transitions
	err    func(job Job, attempt int) error
}

func (r *recorder) run(_ context.Context, job Job) error {
	r.mu.Lock()
	r.runs = append(r.runs, job)
	n := 0
	for _, j := range r.runs {
		if j.id() == job.id() {
			n++
		}
	}
	fn := r.err
	r.mu.Unlock()
	if fn != nil {
		return fn(job, n)
	}
	return nil
}

func (r *recorder) onChange(job Job, done bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf("%s %v", job.id(), done))
}

func (r *recorder) runCount(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, j := range r.runs {
		if j.id() == id {
			n++
		}
	}
	return n
}

func newQueue(t *testing.T, rec *recorder) (*Queue, anystore.DB) {
	t.Helper()
	db, err := anystore.Open(context.Background(), filepath.Join(t.TempDir(), "meta.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	q, err := NewQueue(context.Background(), db, rec.run, rec.onChange)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	return q, db
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition never held")
}

func TestQueueRunSuccess(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{}
	q, _ := newQueue(t, rec)
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	waitFor(t, func() bool { return rec.runCount("durable/sp1/f1") == 1 })
	waitFor(t, func() bool {
		_, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && !ok
	})
	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Contains(t, rec.events, "durable/sp1/f1 false", "enqueue event")
	assert.Contains(t, rec.events, "durable/sp1/f1 true", "done event")
}

func TestQueueBackoffAndManualKick(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{err: func(job Job, attempt int) error {
		if attempt == 1 {
			return errors.New("transient")
		}
		return nil
	}}
	q, _ := newQueue(t, rec)
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	waitFor(t, func() bool { return rec.runCount("durable/sp1/f1") == 1 })
	waitFor(t, func() bool {
		job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && ok && job.Attempts == 1
	})
	job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "transient", job.LastErr)
	assert.False(t, job.Limited)
	assert.True(t, job.NextAt.After(time.Now()), "failed job must back off")
	assert.Equal(t, 1, rec.runCount("durable/sp1/f1"), "must not retry before NextAt")

	// Manual retry bypasses the backoff; the second attempt succeeds.
	kicked, err := q.KickJob(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	require.True(t, kicked)
	waitFor(t, func() bool {
		_, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && !ok
	})
	assert.Equal(t, 2, rec.runCount("durable/sp1/f1"))
}

func TestQueueLimited(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{err: func(Job, int) error { return fmt.Errorf("%w: f1", ErrLimited) }}
	q, _ := newQueue(t, rec)
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	waitFor(t, func() bool {
		job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && ok && job.Limited
	})
	job, _, err := q.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	assert.True(t, job.NextAt.After(time.Now().Add(time.Minute)), "limited parks on the slow cadence")
}

func TestQueuePersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{err: func(Job, int) error { return errors.New("down") }}
	q, db := newQueue(t, rec)
	q.Run()
	require.NoError(t, q.Enqueue(ctx, KindPin, "sp1", "f1"))
	waitFor(t, func() bool { return rec.runCount("pin/sp1/f1") == 1 })
	q.Close()

	// New process: the persisted job is picked up — a job that ran
	// before is due at once — and runs to success.
	rec2 := &recorder{}
	q2, err := NewQueue(ctx, db, rec2.run, rec2.onChange)
	require.NoError(t, err)
	t.Cleanup(q2.Close)
	q2.Run()
	waitFor(t, func() bool { return rec2.runCount("pin/sp1/f1") == 1 })
	waitFor(t, func() bool {
		_, ok, err := q2.Get(ctx, KindPin, "sp1", "f1")
		return err == nil && !ok
	})
}

func TestQueueListSpaceAndRemove(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{err: func(Job, int) error { return errors.New("down") }}
	q, _ := newQueue(t, rec)
	// Not running: exercise the bookkeeping only.
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	require.NoError(t, q.Enqueue(ctx, KindPin, "sp1", "f2"))
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp2", "f3"))

	jobs, err := q.ListSpace(ctx, "sp1")
	require.NoError(t, err)
	require.Len(t, jobs, 2)

	require.NoError(t, q.Remove(ctx, KindDurable, "sp1", "f1"))
	jobs, err = q.ListSpace(ctx, "sp1")
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, "f2", jobs[0].FileId)

	kicked, err := q.KickJob(ctx, KindDurable, "sp1", "missing")
	require.NoError(t, err)
	assert.False(t, kicked)

	// Space deletion drops every remaining job of that space only.
	require.NoError(t, q.RemoveSpace(ctx, "sp1"))
	jobs, err = q.ListSpace(ctx, "sp1")
	require.NoError(t, err)
	assert.Empty(t, jobs)
	jobs, err = q.ListSpace(ctx, "sp2")
	require.NoError(t, err)
	assert.Len(t, jobs, 1)
}

func TestEnqueueDelayedSchedulesFuture(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{}
	q, _ := newQueue(t, rec)

	require.NoError(t, q.EnqueueDelayed(ctx, KindDurable, "sp", "f1", time.Hour))
	job, ok, err := q.Get(ctx, KindDurable, "sp", "f1")
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, job.NextAt.After(time.Now().Add(30*time.Minute)), "job is scheduled well into the future")

	// It must NOT run while not due.
	time.Sleep(150 * time.Millisecond)
	require.Zero(t, rec.runCount("durable/sp/f1"), "delayed job ran before it was due")
}

func TestEnqueueDelayedKeepsExistingSchedule(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{}
	q, _ := newQueue(t, rec)

	// An existing due-now durable job (e.g. the creator's) must not be
	// pushed into the future by a downloader's delayed enqueue.
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp", "f1"))
	require.NoError(t, q.EnqueueDelayed(ctx, KindDurable, "sp", "f1", time.Hour))
	job, ok, err := q.Get(ctx, KindDurable, "sp", "f1")
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, job.NextAt.After(time.Now().Add(time.Minute)), "existing due job must keep its schedule")
}

// TestQueueRestartResetsBackoff pins the offline-then-online restart: a
// job that backed off while the network was down runs at once in the
// next process, without a manual kick.
func TestQueueRestartResetsBackoff(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{err: func(Job, int) error { return errors.New("dial: network unreachable") }}
	q, db := newQueue(t, rec)
	q.Run()
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	waitFor(t, func() bool {
		job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && ok && job.Attempts == 1 && job.NextAt.After(time.Now())
	})
	q.Close()

	rec2 := &recorder{}
	q2, err := NewQueue(ctx, db, rec2.run, rec2.onChange)
	require.NoError(t, err)
	t.Cleanup(q2.Close)
	q2.Run()
	waitFor(t, func() bool {
		_, ok, err := q2.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && !ok
	})
	assert.Equal(t, 1, rec2.runCount("durable/sp1/f1"))
}

// TestQueueRestartRestartsBackoff pins that a restart while still
// offline starts the backoff over: the next wait is the base step, not
// the long one earned in the previous session.
func TestQueueRestartRestartsBackoff(t *testing.T) {
	ctx := context.Background()
	down := func(Job, int) error { return errors.New("dial: network unreachable") }
	q, db := newQueue(t, &recorder{err: down})
	q.Run()
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	// Three failures in a row: the wait has grown to 2 minutes.
	for n := 1; n <= 3; n++ {
		waitFor(t, func() bool {
			job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
			return err == nil && ok && job.Attempts == n
		})
		if n < 3 {
			_, err := q.KickJob(ctx, KindDurable, "sp1", "f1")
			require.NoError(t, err)
		}
	}
	q.Close()

	q2, err := NewQueue(ctx, db, (&recorder{err: down}).run, nil)
	require.NoError(t, err)
	t.Cleanup(q2.Close)
	q2.Run()
	waitFor(t, func() bool {
		job, ok, err := q2.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && ok && job.Attempts == 1 && job.NextAt.After(time.Now())
	})
	job, _, err := q2.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	assert.True(t, job.NextAt.Before(time.Now().Add(baseBackoff+5*time.Second)), "backoff starts over at the base step")
}

// TestQueueRestartKeepsDelayedSchedule pins that a job which never ran
// (the takeover stagger) is not pulled forward by a restart.
func TestQueueRestartKeepsDelayedSchedule(t *testing.T) {
	ctx := context.Background()
	q, db := newQueue(t, &recorder{})
	require.NoError(t, q.EnqueueDelayed(ctx, KindDurable, "sp1", "f1", time.Hour))
	q.Close()

	rec2 := &recorder{}
	q2, err := NewQueue(ctx, db, rec2.run, rec2.onChange)
	require.NoError(t, err)
	t.Cleanup(q2.Close)
	q2.Run()
	time.Sleep(100 * time.Millisecond)
	job, ok, err := q2.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, job.NextAt.After(time.Now().Add(30*time.Minute)))
	assert.Zero(t, rec2.runCount("durable/sp1/f1"))
}

// TestQueueNoFileNodes pins the local-only network: the job stays
// pending on the short cadence and counts no failed attempt.
func TestQueueNoFileNodes(t *testing.T) {
	ctx := context.Background()
	rec := &recorder{err: func(Job, int) error { return ErrNoFileNodes }}
	q, db := newQueue(t, rec)
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	waitFor(t, func() bool {
		job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && ok && job.LastErr != ""
	})
	job, _, err := q.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	assert.Zero(t, job.Attempts, "nothing was attempted")
	assert.False(t, job.Limited)
	assert.True(t, job.NextAt.After(time.Now()), "parked, not spinning")
	assert.True(t, job.NextAt.Before(time.Now().Add(limitedBackoff)), "short cadence: nodes may appear")
	assert.Equal(t, 1, rec.runCount("durable/sp1/f1"))
	q.Close()

	// A new process re-checks at once.
	rec2 := &recorder{}
	q2, err := NewQueue(ctx, db, rec2.run, rec2.onChange)
	require.NoError(t, err)
	t.Cleanup(q2.Close)
	q2.Run()
	waitFor(t, func() bool {
		_, ok, err := q2.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && !ok
	})
}

// TestQueueRunsJobsConcurrently pins that one long job does not hold
// the others: a blocked backup and a pin run side by side.
func TestQueueRunsJobsConcurrently(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	rec := &recorder{}
	rec.err = func(job Job, _ int) error {
		if job.FileId == "slow" {
			<-release
		}
		return nil
	}
	q, _ := newQueue(t, rec)
	t.Cleanup(func() { close(release) })
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "slow"))
	waitFor(t, func() bool { return rec.runCount("durable/sp1/slow") == 1 })
	require.NoError(t, q.Enqueue(ctx, KindPin, "sp1", "f2"))
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f3"))
	waitFor(t, func() bool {
		_, pinPending, _ := q.Get(ctx, KindPin, "sp1", "f2")
		_, durPending, _ := q.Get(ctx, KindDurable, "sp1", "f3")
		return !pinPending && !durPending
	})
	assert.Equal(t, 1, rec.runCount("durable/sp1/slow"), "a running job is never started twice")
}

// TestQueueRemoveCancelsRunningJob pins that removing a job (file
// deleted) stops its attempt instead of letting the upload finish.
func TestQueueRemoveCancelsRunningJob(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	cancelled := make(chan struct{})
	q, err := NewQueue(ctx, mustDB(t), func(jobCtx context.Context, _ Job) error {
		close(started)
		<-jobCtx.Done()
		close(cancelled)
		return jobCtx.Err()
	}, nil)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	<-started
	require.NoError(t, q.Remove(ctx, KindDurable, "sp1", "f1"))
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the running attempt was not cancelled")
	}
	waitFor(t, func() bool {
		_, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && !ok
	})
}

func mustDB(t *testing.T) anystore.DB {
	t.Helper()
	db, err := anystore.Open(context.Background(), filepath.Join(t.TempDir(), "meta.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// A runner's nil after its own context ended is not a success: the job
// settles as a failed attempt and stays queued while the queue runs
// on. (The gate a runner reads on an ended context reads "space gone"
// and returns nil.)
func TestQueueRunnerNilAfterJobContextEndedKeepsJob(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "meta.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	started := make(chan struct{}, 8)
	q, err := NewQueue(ctx, db, func(jobCtx context.Context, _ Job) error {
		started <- struct{}{}
		<-jobCtx.Done()
		return nil
	}, nil)
	require.NoError(t, err)
	q.Run()
	t.Cleanup(q.Close)
	id := Job{Kind: KindDurable, SpaceId: "sp1", FileId: "f1"}.id()
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	<-started
	q.mu.Lock()
	rj := q.running[id]
	q.mu.Unlock()
	require.NotNil(t, rj)
	rj.cancel()
	waitFor(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		_, running := q.running[id]
		return !running
	})
	job, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	require.True(t, ok, "the job survives its runner's ended context")
	assert.Equal(t, 1, job.Attempts)
	assert.Contains(t, job.LastErr, "context canceled")
}

func TestBlockSpace_PreventsDispatchAndDoesNotStarveOtherSpacesPastDueBatch(t *testing.T) {
	ctx := context.Background()
	db := mustDB(t)

	busyStarted := make(chan struct{}, workers)
	releaseBusy := make(chan struct{})
	var (
		mu       sync.Mutex
		launched []string
	)
	q, err := NewQueue(ctx, db, func(jobCtx context.Context, job Job) error {
		if job.SpaceId == "sp-busy" {
			busyStarted <- struct{}{}
			select {
			case <-releaseBusy:
			case <-jobCtx.Done():
				return jobCtx.Err()
			}
			return nil
		}
		mu.Lock()
		launched = append(launched, job.SpaceId+"/"+job.FileId)
		mu.Unlock()
		return nil
	}, nil)
	require.NoError(t, err)
	q.Run()
	t.Cleanup(q.Close)

	for i := range workers {
		require.NoError(t, q.Enqueue(ctx, KindDurable, "sp-busy", fmt.Sprintf("b-%d", i)))
	}
	for range workers {
		<-busyStarted
	}

	// Queue more than dueBatch (64) jobs on sp-offload before sp-healthy's job
	// so pickDueLocked must skip blocked rows rather than starving sp-healthy.
	for i := range dueBatch + 16 {
		require.NoError(t, q.Enqueue(ctx, KindPin, "sp-offload", fmt.Sprintf("v-%d", i)))
	}
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp-healthy", "ok-1"))

	unblock := q.BlockSpace("sp-offload")
	require.ErrorIs(t, q.Enqueue(ctx, KindPin, "sp-offload", "late-pin"), ErrSpaceBlocked)
	_, kickErr := q.KickJob(ctx, KindPin, "sp-offload", "v-0")
	require.ErrorIs(t, kickErr, ErrSpaceBlocked)
	require.NoError(t, q.Remove(ctx, KindPin, "sp-offload", "v-0"))

	close(releaseBusy)
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(launched) == 1 && launched[0] == "sp-healthy/ok-1"
	})

	require.NoError(t, q.RemoveSpace(ctx, "sp-offload"))
	unblock()
	require.NoError(t, q.Enqueue(ctx, KindPin, "sp-offload", "after-unblock"))
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(launched) == 2 && launched[1] == "sp-offload/after-unblock"
	})
}

func TestQueue_RejectsWriteTxContext(t *testing.T) {
	ctx := context.Background()
	db := mustDB(t)
	q, err := NewQueue(ctx, db, func(context.Context, Job) error { return nil }, nil)
	require.NoError(t, err)

	tx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	require.ErrorIs(t, q.Enqueue(tx.Context(), KindDurable, "sp1", "f1"), ErrWriteTxContext)
	require.ErrorIs(t, q.EnqueueDelayed(tx.Context(), KindPin, "sp1", "f1", time.Second), ErrWriteTxContext)
	require.ErrorIs(t, q.Remove(tx.Context(), KindDurable, "sp1", "f1"), ErrWriteTxContext)
	_, kickErr := q.KickJob(tx.Context(), KindDurable, "sp1", "f1")
	require.ErrorIs(t, kickErr, ErrWriteTxContext)
	require.ErrorIs(t, q.RemoveSpace(tx.Context(), "sp1"), ErrWriteTxContext)
}

func TestQueuePlanRequiredAndWake(t *testing.T) {
	ctx := context.Background()
	var (
		mu       sync.Mutex
		writable = map[string]bool{}
	)
	canWrite := func(spaceId string) bool {
		mu.Lock()
		defer mu.Unlock()
		return writable[spaceId]
	}

	rec := &recorder{err: func(job Job, _ int) error {
		if !canWrite(job.SpaceId) {
			return fmt.Errorf("%w: %s", ErrPlanRequired, job.FileId)
		}
		return nil
	}}
	q, _ := newQueue(t, rec)
	q.Run()

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f1"))
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp2", "f2"))
	waitFor(t, func() bool {
		j1, ok1, _ := q.Get(ctx, KindDurable, "sp1", "f1")
		j2, ok2, _ := q.Get(ctx, KindDurable, "sp2", "f2")
		return ok1 && j1.PlanRequired && ok2 && j2.PlanRequired
	})

	j1, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, j1.PlanRequired)
	assert.False(t, j1.Limited)
	assert.Zero(t, j1.Attempts, "ErrPlanRequired must not increment Attempts")
	assert.True(t, j1.NextAt.After(time.Now().Add(30*time.Second)))

	// Grant arrives for sp1 only: WakePlanRequired wakes sp1 and leaves sp2 parked.
	mu.Lock()
	writable["sp1"] = true
	mu.Unlock()
	q.WakePlanRequired(canWrite)

	waitFor(t, func() bool {
		_, ok, err := q.Get(ctx, KindDurable, "sp1", "f1")
		return err == nil && !ok
	})
	j2, ok, err := q.Get(ctx, KindDurable, "sp2", "f2")
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, j2.PlanRequired, "non-writable space stays parked")
}

func TestQueue_WakePlanRequired_NotifiesBackedOffJobsOnLapseAndGrantArrival(t *testing.T) {
	ctx := context.Background()
	var (
		mu       sync.Mutex
		writable = true
		failNet  = true
		events   []Job
	)
	canWrite := func(string) bool {
		mu.Lock()
		defer mu.Unlock()
		return writable
	}

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "q.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	q, err := NewQueue(ctx, db, func(_ context.Context, _ Job) error {
		mu.Lock()
		shouldFail := failNet
		can := writable
		mu.Unlock()
		if !can {
			return ErrPlanRequired
		}
		if shouldFail {
			return errors.New("temporary network failure")
		}
		return nil
	}, func(job Job, done bool) {
		if !done {
			mu.Lock()
			events = append(events, job)
			mu.Unlock()
		}
	})
	require.NoError(t, err)
	q.SetCanWriteFn(canWrite)
	q.Run()
	t.Cleanup(q.Close)

	// Enqueue while writable; job fails with a transient error and enters 30s backoff (PlanRequired == false).
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f-backoff"))
	waitFor(t, func() bool {
		j, ok, _ := q.Get(ctx, KindDurable, "sp1", "f-backoff")
		return ok && j.Attempts == 1 && !j.PlanRequired
	})

	mu.Lock()
	eventsBeforeLapse := len(events)
	writable = false
	mu.Unlock()

	// Grant lapses while job is in backoff: WakePlanRequired notifies subscribers immediately.
	q.WakePlanRequired(canWrite)
	mu.Lock()
	afterLapse := len(events)
	mu.Unlock()
	assert.Equal(t, eventsBeforeLapse+1, afterLapse, "grant lapse notifies backed-off durable job immediately")

	// Repeated auth notifications while still non-writable do not spam duplicate events.
	q.WakePlanRequired(canWrite)
	mu.Lock()
	assert.Equal(t, afterLapse, len(events))
	mu.Unlock()

	// Grant arrives while job is still inside its 30s backoff: WakePlanRequired notifies and wakes immediately.
	mu.Lock()
	writable = true
	failNet = false
	mu.Unlock()
	q.WakePlanRequired(canWrite)

	waitFor(t, func() bool {
		_, ok, err := q.Get(ctx, KindDurable, "sp1", "f-backoff")
		return err == nil && !ok
	})
}

func TestQueue_WakePlanRequired_EnqueueBeforeWakeDoesNotHideTransition(t *testing.T) {
	ctx := context.Background()
	var (
		mu       sync.Mutex
		writable = false
	)
	canWrite := func(string) bool {
		mu.Lock()
		defer mu.Unlock()
		return writable
	}

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "q.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	q, err := NewQueue(ctx, db, func(context.Context, Job) error {
		if !canWrite("") {
			return ErrPlanRequired
		}
		return nil
	}, nil)
	require.NoError(t, err)
	q.SetCanWriteFn(canWrite)
	q.Run()
	t.Cleanup(q.Close)

	// File A is scheduled delayed (takeover stagger) while the space is non-writable (PlanRequired == false, NextAt in future).
	require.NoError(t, q.EnqueueDelayed(ctx, KindDurable, "sp1", "file-a", time.Hour))

	// Grant arrives, and File B is enqueued in the SAME space BEFORE WakePlanRequired runs.
	mu.Lock()
	writable = true
	mu.Unlock()
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "file-b"))

	// WakePlanRequired must still detect false -> true for sp1 and wake File A immediately.
	q.WakePlanRequired(canWrite)
	waitFor(t, func() bool {
		_, okA, errA := q.Get(ctx, KindDurable, "sp1", "file-a")
		_, okB, errB := q.Get(ctx, KindDurable, "sp1", "file-b")
		return errA == nil && !okA && errB == nil && !okB
	})
}

func TestQueue_WakePlanRequired_RacesInFlightPlanRequiredSettlement(t *testing.T) {
	ctx := context.Background()
	var (
		mu       sync.Mutex
		writable = false
	)
	canWrite := func(string) bool {
		mu.Lock()
		defer mu.Unlock()
		return writable
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "q.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	q, err := NewQueue(ctx, db, func(_ context.Context, _ Job) error {
		if !canWrite("") {
			once.Do(func() {
				close(entered)
				<-release
			})
			return ErrPlanRequired
		}
		return nil
	}, nil)
	require.NoError(t, err)
	q.SetCanWriteFn(canWrite)
	q.Run()
	t.Cleanup(q.Close)

	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "f-race"))
	<-entered

	// Waking an unrelated space (sp2 writable, sp1 still non-writable) must NOT bump sp1's spaceWakeSeq.
	q.WakePlanRequired(func(sp string) bool { return sp == "sp2" })
	q.mu.Lock()
	assert.Zero(t, q.spaceWakeSeq["sp1"])
	q.mu.Unlock()

	// Grant arrives and WakePlanRequired completes BEFORE the failing attempt settles PlanRequired=true.
	mu.Lock()
	writable = true
	mu.Unlock()
	q.WakePlanRequired(canWrite)
	close(release)

	// Settlement must notice the concurrent grant wake and re-run immediately instead of parking for planReqBackoff.
	waitFor(t, func() bool {
		_, ok, gerr := q.Get(ctx, KindDurable, "sp1", "f-race")
		return gerr == nil && !ok
	})

	// Once all durable jobs and in-flight claims for sp1 have drained, WakePlanRequired / RemoveSpace prunes spaceWakeSeq.
	q.WakePlanRequired(canWrite)
	waitFor(t, func() bool {
		q.mu.Lock()
		_, hasWake := q.spaceWakeSeq["sp1"]
		q.mu.Unlock()
		return !hasWake
	})
}

func TestQueue_WakePlanRequired_ConcurrentEnqueueAdvancesSpaceWritable(t *testing.T) {
	ctx := context.Background()
	type statusEvent struct {
		fileId string
		state  space.FileSyncState
	}
	var (
		mu       sync.Mutex
		writable = false
		events   []statusEvent
	)
	canWrite := func(string) bool {
		mu.Lock()
		defer mu.Unlock()
		return writable
	}

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "q.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	q, err := NewQueue(ctx, db, func(_ context.Context, job Job) error {
		if !canWrite(job.SpaceId) {
			return ErrPlanRequired
		}
		if job.FileId == "file-b" {
			return errors.New("temporary network failure")
		}
		return nil
	}, func(job Job, done bool) {
		if done || job.Kind != KindDurable {
			return
		}
		state := space.FileStateInFlight
		if job.PlanRequired || (!canWrite(job.SpaceId) && !job.Limited) {
			state = space.FileStatePlanRequired
		}
		mu.Lock()
		events = append(events, statusEvent{fileId: job.FileId, state: state})
		mu.Unlock()
	})
	require.NoError(t, err)
	q.SetCanWriteFn(canWrite)
	q.Run()
	t.Cleanup(q.Close)

	// file-a is queued while !writable and settles into PlanRequired (q.spaceWritable["sp1"] == false).
	require.NoError(t, q.Enqueue(ctx, KindDurable, "sp1", "file-a"))
	waitFor(t, func() bool {
		j, ok, _ := q.Get(ctx, KindDurable, "sp1", "file-a")
		return ok && j.PlanRequired
	})
	q.mu.Lock()
	require.False(t, q.spaceWritable["sp1"])
	q.mu.Unlock()

	// canWrite flips to true; Enqueue(file-b) runs concurrently DURING WakePlanRequired's scan outside q.mu.
	mu.Lock()
	writable = true
	mu.Unlock()

	inScan := make(chan struct{})
	enqueuedB := make(chan struct{})
	var enqueueErr error
	go func() {
		<-inScan
		enqueueErr = q.Enqueue(ctx, KindDurable, "sp1", "file-b")
		close(enqueuedB)
	}()

	var sp1Calls atomic.Int32
	q.WakePlanRequired(func(sp string) bool {
		if sp == "sp1" && sp1Calls.Add(1) == 2 {
			close(inScan)
			<-enqueuedB
		}
		return canWrite(sp)
	})
	require.NoError(t, enqueueErr)

	// q.spaceWritable["sp1"] must have advanced to true despite concurrent Enqueue bumping spaceGen["sp1"].
	q.mu.Lock()
	assert.True(t, q.spaceWritable["sp1"], "WakePlanRequired must advance spaceWritable to true even when Enqueue runs mid-scan")
	q.mu.Unlock()

	// file-a finishes; file-b fails once with transient error and sits in backoff (PlanRequired == false).
	waitFor(t, func() bool {
		_, okA, _ := q.Get(ctx, KindDurable, "sp1", "file-a")
		jB, okB, _ := q.Get(ctx, KindDurable, "sp1", "file-b")
		return !okA && okB && jB.Attempts == 1 && !jB.PlanRequired
	})

	// Flip canWrite back true -> false: WakePlanRequired must recognize the true -> false transition
	// and emit FileStatePlanRequired for file-b.
	mu.Lock()
	events = nil
	writable = false
	mu.Unlock()
	q.WakePlanRequired(canWrite)

	q.mu.Lock()
	assert.False(t, q.spaceWritable["sp1"])
	q.mu.Unlock()
	mu.Lock()
	require.Len(t, events, 1)
	assert.Equal(t, statusEvent{fileId: "file-b", state: space.FileStatePlanRequired}, events[0])
	mu.Unlock()

	// Also verify the empty-scan / unseen-in-scan branch: sp2 had file-c queued while !writable,
	// file-c is removed right before WakePlanRequired(true) scans, and file-d is enqueued mid-scan.
	require.NoError(t, q.Remove(ctx, KindDurable, "sp1", "file-b"))
	require.NoError(t, q.EnqueueDelayed(ctx, KindDurable, "sp2", "file-c", time.Hour))
	require.NoError(t, q.Remove(ctx, KindDurable, "sp2", "file-c"))
	q.mu.Lock()
	require.False(t, q.spaceWritable["sp2"])
	q.mu.Unlock()

	mu.Lock()
	writable = true
	mu.Unlock()
	inEmptyScan := make(chan struct{})
	enqueuedD := make(chan struct{})
	var enqueueDErr error
	go func() {
		<-inEmptyScan
		enqueueDErr = q.EnqueueDelayed(ctx, KindDurable, "sp2", "file-d", time.Hour)
		close(enqueuedD)
	}()
	var defaultCalls atomic.Int32
	q.WakePlanRequired(func(sp string) bool {
		if sp == "" && defaultCalls.Add(1) == 1 {
			close(inEmptyScan)
			<-enqueuedD
		}
		return canWrite(sp)
	})
	require.NoError(t, enqueueDErr)

	q.mu.Lock()
	assert.True(t, q.spaceWritable["sp2"], "mid-scan Enqueue on empty scan must also advance spaceWritable to true")
	q.mu.Unlock()

	mu.Lock()
	events = nil
	writable = false
	mu.Unlock()
	q.WakePlanRequired(canWrite)
	mu.Lock()
	require.Len(t, events, 1)
	assert.Equal(t, statusEvent{fileId: "file-d", state: space.FileStatePlanRequired}, events[0])
	mu.Unlock()
}

func TestQueue_WakePlanRequired_PerJobBaselinesAndSerializedWakes(t *testing.T) {
	type queueHarness struct {
		q           *Queue
		setWritable func(bool)
		canWrite    func(string) bool
		lastState   func(fileId string) (space.FileSyncState, bool)
	}
	newHarness := func(t *testing.T, initialWritable bool, runErr func(job Job, can bool) error) queueHarness {
		t.Helper()
		var (
			mu       sync.Mutex
			writable = initialWritable
			latest   = map[string]space.FileSyncState{}
		)
		canWrite := func(string) bool {
			mu.Lock()
			defer mu.Unlock()
			return writable
		}
		setWritable := func(v bool) {
			mu.Lock()
			writable = v
			mu.Unlock()
		}
		lastState := func(fileId string) (space.FileSyncState, bool) {
			mu.Lock()
			defer mu.Unlock()
			st, ok := latest[fileId]
			return st, ok
		}
		db, err := anystore.Open(context.Background(), filepath.Join(t.TempDir(), "q.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		q, err := NewQueue(context.Background(), db, func(_ context.Context, job Job) error {
			return runErr(job, canWrite(job.SpaceId))
		}, func(job Job, done bool) {
			if job.Kind != KindDurable {
				return
			}
			state := space.FileStateInFlight
			switch {
			case done:
				state = space.FileStateDurable
			case job.PlanRequired || (!canWrite(job.SpaceId) && !job.Limited):
				state = space.FileStatePlanRequired
			}
			mu.Lock()
			latest[job.FileId] = state
			mu.Unlock()
		})
		require.NoError(t, err)
		q.SetCanWriteFn(canWrite)
		q.Run()
		t.Cleanup(q.Close)
		return queueHarness{
			q:           q,
			setWritable: setWritable,
			canWrite:    canWrite,
			lastState:   lastState,
		}
	}

	t.Run("1A_mid_scan_enqueue_while_gated_not_clobbered_by_phase3", func(t *testing.T) {
		ctx := context.Background()
		h := newHarness(t, false, func(_ Job, can bool) error {
			if !can {
				return ErrPlanRequired
			}
			return nil
		})

		inEmptyScan := make(chan struct{})
		midDone := make(chan struct{})
		var enqErr error
		go func() {
			<-inEmptyScan
			enqErr = h.q.EnqueueDelayed(ctx, KindDurable, "sp1", "f-1a", time.Hour)
			h.setWritable(true)
			close(midDone)
		}()
		var defCalls atomic.Int32
		h.q.WakePlanRequired(func(sp string) bool {
			if sp == "" && defCalls.Add(1) == 1 {
				close(inEmptyScan)
				<-midDone
			}
			return h.canWrite(sp)
		})
		require.NoError(t, enqErr)

		h.q.WakePlanRequired(h.canWrite)
		waitFor(t, func() bool {
			_, ok, err := h.q.Get(ctx, KindDurable, "sp1", "f-1a")
			st, hasSt := h.lastState("f-1a")
			return err == nil && !ok && hasSt && st == space.FileStateDurable
		})
	})

	t.Run("1B_two_files_same_space_different_writability_baselines", func(t *testing.T) {
		ctx := context.Background()
		h := newHarness(t, true, func(_ Job, can bool) error {
			if !can {
				return ErrPlanRequired
			}
			return nil
		})

		require.NoError(t, h.q.EnqueueDelayed(ctx, KindDurable, "sp1", "f1", time.Hour))
		h.setWritable(false)
		require.NoError(t, h.q.EnqueueDelayed(ctx, KindDurable, "sp1", "f2", time.Hour))
		st1, _ := h.lastState("f1")
		st2, _ := h.lastState("f2")
		assert.Equal(t, space.FileStateInFlight, st1)
		assert.Equal(t, space.FileStatePlanRequired, st2)

		h.setWritable(true)
		h.q.WakePlanRequired(h.canWrite)
		waitFor(t, func() bool {
			_, ok2, err := h.q.Get(ctx, KindDurable, "sp1", "f2")
			st, _ := h.lastState("f2")
			return err == nil && !ok2 && st == space.FileStateDurable
		})

		h.setWritable(false)
		h.q.WakePlanRequired(h.canWrite)
		st1, _ = h.lastState("f1")
		assert.Equal(t, space.FileStatePlanRequired, st1)
	})

	t.Run("1C_transient_backoff_updates_per_job_emitted_writable", func(t *testing.T) {
		ctx := context.Background()
		entered := make(chan struct{})
		release := make(chan struct{})
		var (
			once sync.Once
			h    queueHarness
		)
		h = newHarness(t, false, func(job Job, _ bool) error {
			once.Do(func() {
				close(entered)
				<-release
			})
			if !h.canWrite(job.SpaceId) {
				return ErrPlanRequired
			}
			return errors.New("temporary network failure")
		})

		require.NoError(t, h.q.Enqueue(ctx, KindDurable, "sp1", "f-1c"))
		<-entered
		st, _ := h.lastState("f-1c")
		assert.Equal(t, space.FileStatePlanRequired, st)

		h.setWritable(true)
		close(release)
		waitFor(t, func() bool {
			j, ok, _ := h.q.Get(ctx, KindDurable, "sp1", "f-1c")
			cur, _ := h.lastState("f-1c")
			return ok && j.Attempts == 1 && !j.PlanRequired && cur == space.FileStateInFlight
		})

		h.setWritable(false)
		h.q.WakePlanRequired(h.canWrite)
		st, _ = h.lastState("f-1c")
		assert.Equal(t, space.FileStatePlanRequired, st)
	})

	t.Run("1D_concurrent_wake_plan_required_serialized", func(t *testing.T) {
		ctx := context.Background()
		h := newHarness(t, true, func(_ Job, can bool) error {
			if !can {
				return ErrPlanRequired
			}
			return errors.New("temporary network failure")
		})

		require.NoError(t, h.q.Enqueue(ctx, KindDurable, "sp1", "f-1d"))
		waitFor(t, func() bool {
			j, ok, _ := h.q.Get(ctx, KindDurable, "sp1", "f-1d")
			return ok && j.Attempts == 1
		})

		w1InPhase2 := make(chan struct{})
		releaseW1 := make(chan struct{})
		var w1Done sync.WaitGroup
		w1Done.Add(1)
		var w1Calls atomic.Int32
		go func() {
			defer w1Done.Done()
			h.q.WakePlanRequired(func(sp string) bool {
				if sp == "sp1" && w1Calls.Add(1) == 2 {
					close(w1InPhase2)
					<-releaseW1
					return true
				}
				return h.canWrite(sp)
			})
		}()

		<-w1InPhase2
		h.setWritable(false)
		var w2Done sync.WaitGroup
		w2Done.Add(1)
		go func() {
			defer w2Done.Done()
			h.q.WakePlanRequired(h.canWrite)
		}()
		time.Sleep(5 * time.Millisecond)
		close(releaseW1)
		w1Done.Wait()
		w2Done.Wait()

		h.q.mu.Lock()
		assert.False(t, h.q.spaceWritable["sp1"], "serialized w2 must leave spaceWritable=false")
		h.q.mu.Unlock()
		st, _ := h.lastState("f-1d")
		assert.Equal(t, space.FileStatePlanRequired, st)
	})

	t.Run("restart_seeds_space_scoped_untried_takeover_track", func(t *testing.T) {
		ctx := context.Background()
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "q-restart.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		// Session 1 persists an untried delayed takeover row.
		q1, err := NewQueue(ctx, db, func(context.Context, Job) error { return nil }, nil)
		require.NoError(t, err)
		require.NoError(t, q1.EnqueueDelayed(ctx, KindDurable, "sp1", "f-persisted", time.Hour))
		q1.Close()

		// Session 2 boots with defaultCanWrite == false, but a cached space-scoped grant on "sp1".
		var sp1Writable atomic.Bool
		sp1Writable.Store(true)
		canWrite := func(sp string) bool {
			return sp == "sp1" && sp1Writable.Load()
		}
		var (
			mu     sync.Mutex
			events []space.FileSyncState
		)
		q2, err := NewQueue(ctx, db, func(context.Context, Job) error { return nil }, func(job Job, done bool) {
			if done || job.Kind != KindDurable {
				return
			}
			state := space.FileStateInFlight
			if job.PlanRequired || (!canWrite(job.SpaceId) && !job.Limited) {
				state = space.FileStatePlanRequired
			}
			mu.Lock()
			events = append(events, state)
			mu.Unlock()
		})
		require.NoError(t, err)
		q2.SetCanWriteFn(canWrite)
		q2.Run()
		t.Cleanup(q2.Close)

		// Space-scoped grant on "sp1" lapses: seeded jobTracks must emit FileStatePlanRequired.
		sp1Writable.Store(false)
		q2.WakePlanRequired(canWrite)
		mu.Lock()
		require.Len(t, events, 1)
		assert.Equal(t, space.FileStatePlanRequired, events[0])
		mu.Unlock()
	})

	t.Run("mid_notify_flap_reemits_settled_state", func(t *testing.T) {
		ctx := context.Background()
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "q-flap.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		var (
			sp1Writable atomic.Bool
			flapOnce    sync.Once
			mu          sync.Mutex
			observed    []space.FileSyncState
		)
		canWrite := func(sp string) bool {
			return sp == "sp1" && sp1Writable.Load()
		}
		q, err := NewQueue(ctx, db, func(_ context.Context, job Job) error {
			if !canWrite(job.SpaceId) {
				return ErrPlanRequired
			}
			return errors.New("temporary network failure")
		}, func(job Job, done bool) {
			if done || job.Kind != KindDurable {
				return
			}
			// Simulate subscriber reading InFlight right before grant drops mid-notify (wBefore=true, wAfter=false).
			state := space.FileStateInFlight
			if job.PlanRequired || (!canWrite(job.SpaceId) && !job.Limited) {
				state = space.FileStatePlanRequired
			}
			mu.Lock()
			observed = append(observed, state)
			mu.Unlock()
			if state == space.FileStateInFlight {
				flapOnce.Do(func() {
					sp1Writable.Store(false)
				})
			}
		})
		require.NoError(t, err)
		q.SetCanWriteFn(canWrite)
		q.Run()
		t.Cleanup(q.Close)

		require.NoError(t, q.EnqueueDelayed(ctx, KindDurable, "sp1", "f-flap", time.Hour))
		sp1Writable.Store(true)
		q.WakePlanRequired(canWrite)
		// Follow-up WakePlanRequired for the mid-notify true->false drop must re-emit FileStatePlanRequired
		// even though defaultCanWrite("") was false throughout.
		q.WakePlanRequired(canWrite)

		mu.Lock()
		require.NotEmpty(t, observed)
		assert.Equal(t, space.FileStatePlanRequired, observed[len(observed)-1])
		mu.Unlock()
	})

	t.Run("space_gen_monotonic_across_remove_space_aba", func(t *testing.T) {
		ctx := context.Background()
		h := newHarness(t, true, func(_ Job, _ bool) error { return nil })

		require.NoError(t, h.q.EnqueueDelayed(ctx, KindDurable, "sp1", "f-old", time.Hour))
		require.NoError(t, h.q.Remove(ctx, KindDurable, "sp1", "f-old"))

		inEmptyScan := make(chan struct{})
		reInserted := make(chan struct{})
		var midErr error
		go func() {
			<-inEmptyScan
			if err := h.q.RemoveSpace(ctx, "sp1"); err != nil {
				midErr = err
				close(reInserted)
				return
			}
			midErr = h.q.EnqueueDelayed(ctx, KindDurable, "sp1", "f-new", time.Hour)
			close(reInserted)
		}()
		var defCalls atomic.Int32
		h.q.WakePlanRequired(func(sp string) bool {
			if sp == "" && defCalls.Add(1) == 1 {
				close(inEmptyScan)
				<-reInserted
			}
			return h.canWrite(sp)
		})
		require.NoError(t, midErr)

		h.q.mu.Lock()
		_, hasWritable := h.q.spaceWritable["sp1"]
		gen := h.q.spaceGen["sp1"]
		h.q.mu.Unlock()
		assert.True(t, hasWritable, "monotonic nextSpaceGen must prevent Phase 3 from deleting newly re-inserted spaceWritable via ABA")
		assert.Greater(t, gen, uint64(1))
	})
}

func TestQueue_RemoveSpaceDrainsRunningAndTimesOut(t *testing.T) {
	t.Run("drains_even_after_doc_removed", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		db, err := anystore.Open(ctx, filepath.Join(dir, "q.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		started := make(chan struct{})
		release := make(chan struct{})
		cancelled := make(chan struct{})
		q, err := NewQueue(ctx, db, func(rctx context.Context, _ Job) error {
			close(started)
			<-rctx.Done()
			close(cancelled)
			<-release
			return rctx.Err()
		}, nil)
		require.NoError(t, err)
		q.Run()
		unblock := sync.OnceFunc(func() { close(release) })
		t.Cleanup(q.Close)
		t.Cleanup(unblock)

		require.NoError(t, q.Enqueue(ctx, KindPin, "sp1", "f1"))
		<-started
		// Remove doc first so ListSpace is empty while the worker still runs.
		require.NoError(t, q.Remove(ctx, KindPin, "sp1", "f1"))
		<-cancelled

		done := make(chan error, 1)
		go func() { done <- q.RemoveSpace(context.WithoutCancel(ctx), "sp1") }()

		select {
		case err := <-done:
			require.FailNow(t, "RemoveSpace returned while worker still running", "err=%v", err)
		case <-time.After(30 * time.Millisecond):
		}
		unblock()
		require.NoError(t, <-done)
	})

	t.Run("bounded_timeout_for_stuck_runner", func(t *testing.T) {
		orig := removeSpaceDrainTimeout
		removeSpaceDrainTimeout = 50 * time.Millisecond
		t.Cleanup(func() { removeSpaceDrainTimeout = orig })

		ctx := context.Background()
		dir := t.TempDir()
		db, err := anystore.Open(ctx, filepath.Join(dir, "q.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		started := make(chan struct{})
		unstick := make(chan struct{})
		q, err := NewQueue(ctx, db, func(_ context.Context, _ Job) error {
			close(started)
			<-unstick
			return errors.New("stuck")
		}, nil)
		require.NoError(t, err)
		q.Run()
		t.Cleanup(func() {
			close(unstick)
			q.Close()
		})

		require.NoError(t, q.Enqueue(ctx, KindPin, "sp-stuck", "f1"))
		<-started

		err = q.RemoveSpace(context.WithoutCancel(ctx), "sp-stuck")
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestQueue_RejectsOpenTx(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := anystore.Open(ctx, filepath.Join(dir, "q.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	q, err := NewQueue(ctx, db, nil, nil)
	require.NoError(t, err)
	t.Cleanup(q.Close)

	rtx, err := db.ReadTx(ctx)
	require.NoError(t, err)
	defer func() { _ = rtx.Commit() }()
	enqErr := q.Enqueue(rtx.Context(), KindDurable, "sp1", "f1")
	remErr := q.Remove(rtx.Context(), KindDurable, "sp1", "f1")
	_, kerr := q.KickJob(rtx.Context(), KindDurable, "sp1", "f1")
	remSpErr := q.RemoveSpace(rtx.Context(), "sp1")
	require.NoError(t, rtx.Commit())
	require.ErrorIs(t, enqErr, ErrReadTxContext)
	require.ErrorIs(t, remErr, ErrReadTxContext)
	require.ErrorIs(t, kerr, ErrReadTxContext)
	require.ErrorIs(t, remSpErr, ErrReadTxContext)

	wtx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = wtx.Rollback() }()
	wErr := q.Enqueue(wtx.Context(), KindDurable, "sp1", "f1")
	require.NoError(t, wtx.Rollback())
	require.ErrorIs(t, wErr, ErrWriteTxContext)
}
