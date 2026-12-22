package anysyncx

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"go.uber.org/zap"
)

// TreeRegistry resolves the trees of one space for its commonspace: the
// tree manager, the tree syncer and the sync job call it.
type TreeRegistry interface {
	// GetTree returns the live tree, loading its object when needed.
	GetTree(ctx context.Context, treeId string) (objecttree.ObjectTree, error)
	// HasTree reports whether the tree exists in local storage.
	HasTree(ctx context.Context, treeId string) (bool, error)
	// PutTree stores a tree payload a peer delivered.
	PutTree(ctx context.Context, payload treestorage.TreeStorageCreatePayload) error
	// MarkTreeDeleted runs when the settings tree announces a deletion.
	MarkTreeDeleted(ctx context.Context, treeId string) error
	// DeleteTree removes a tree's local state.
	DeleteTree(ctx context.Context, treeId string) error
	// ShouldPullTree decides whether a locally missing tree a head update
	// announces is fetched (selective sync by tree type). An
	// implementation that returns false records the heads so the sync
	// diff converges without the tree's changes.
	ShouldPullTree(ctx context.Context, treeId string, root *treechangeproto.RawTreeChangeWithId, heads []string) bool
	// PullFirst lists the trees a sync round handles before its other
	// trees. It reads what is local: no tree is fetched.
	PullFirst(ctx context.Context) []string
	// PullFirstTypes lists the root change types the sync job
	// materializes ahead of the other trees it fetched. nil: the space
	// syncs one tree at a time, in diff order.
	PullFirstTypes() []string
	// ReleaseTree closes the cached object of a tree the sync job
	// materialized once it has gone a second unused.
	ReleaseTree(treeId string)
}

// SpaceAttachment is the upper layer's part of a loaded space: its
// store and watchers. A space load builds it over the initialised
// commonspace and the runtime closes it after the commonspace.
type SpaceAttachment interface {
	TreeRegistry
	// Start runs before the space is published, under the load's ctx.
	// What it leaves running lives under life, which ends when the
	// runtime starts to close.
	Start(ctx, life context.Context) error
	// Close runs once, after the commonspace closed. drained reports
	// that every call through the runtime's gate has left: false when
	// the close gave up waiting for one.
	Close(drained bool) error
}

// initCloseTimeout bounds the commonspace close of a load that failed.
const initCloseTimeout = 10 * time.Second

// sealTimeout bounds a closing runtime's wait for the calls inside it: an
// inbound stream paced by its peer does not end with the runtime's ctx.
// Var: test seam.
var sealTimeout = 5 * time.Second

// spaceRuntime is the space-cache value: everything loaded for one
// space. The load builds it and Close tears it down; nothing else
// creates or closes a part of it.
type spaceRuntime struct {
	id  string
	app *App
	cs  commonspace.Space
	ts  *treeSyncerAdapter
	att SpaceAttachment
	// storage keeps the space's database open until the attachment has
	// closed; the commonspace releases its own reference earlier.
	storage *storeRef

	// ctx ends when the runtime starts to close.
	ctx    context.Context
	cancel context.CancelFunc
	// ready closes when the runtime is published.
	ready chan struct{}
	// closing is set by a closer before it takes the runtime out of the
	// cache: GetSpace refuses the id from then on instead of waiting
	// for a close that may wait for the caller.
	closing atomic.Bool

	mu       sync.Mutex
	idle     chan struct{}
	inflight int
	sealed   bool

	closeOnce sync.Once
}

func newSpaceRuntime(a *App, id string) *spaceRuntime {
	r := &spaceRuntime{id: id, app: a, ready: make(chan struct{})}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return r
}

func (r *spaceRuntime) Id() string               { return r.id }
func (r *spaceRuntime) Inner() commonspace.Space { return r.cs }

// Attachment is the upper layer's part of the space; nil when no hooks
// were wired at load.
func (r *spaceRuntime) Attachment() SpaceAttachment { return r.att }

func (r *spaceRuntime) SyncHeads(ctx context.Context) error {
	callCtx, release, err := r.enter(ctx, false)
	if err != nil {
		return err
	}
	defer release()
	return r.cs.SyncHeads(callCtx)
}

// published reports whether the runtime serves calls: built, started
// and not closing.
func (r *spaceRuntime) published() bool {
	select {
	case <-r.ready:
	default:
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.sealed
}

// hold admits one call into the runtime and keeps its close back until
// release. With wait a call that arrives before the publish waits for
// it, bounded by ctx and the runtime's lifetime; without, it fails.
func (r *spaceRuntime) hold(ctx context.Context, wait bool) (release func(), err error) {
	select {
	case <-r.ready:
	default:
		if !wait {
			return nil, ErrSpaceClosing
		}
		select {
		case <-r.ready:
		case <-r.ctx.Done():
			return nil, ErrSpaceClosing
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		return nil, ErrSpaceClosing
	}
	r.inflight++
	return r.leave, nil
}

// enter is hold with a context that also ends when the runtime starts
// to close.
func (r *spaceRuntime) enter(ctx context.Context, wait bool) (callCtx context.Context, release func(), err error) {
	leave, err := r.hold(ctx, wait)
	if err != nil {
		return nil, nil, err
	}
	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	return callCtx, func() {
		stop()
		cancel()
		leave()
	}, nil
}

func (r *spaceRuntime) leave() {
	r.mu.Lock()
	r.inflight--
	if r.inflight == 0 && r.idle != nil {
		close(r.idle)
		r.idle = nil
	}
	r.mu.Unlock()
}

// seal refuses new calls and waits for the ones inside, up to
// sealTimeout. drained reports that none is left.
func (r *spaceRuntime) seal() (drained bool) {
	r.mu.Lock()
	r.sealed = true
	var idle chan struct{}
	if r.inflight > 0 {
		idle = make(chan struct{})
		r.idle = idle
	}
	r.mu.Unlock()
	if idle == nil {
		return true
	}
	timer := time.NewTimer(sealTimeout)
	defer timer.Stop()
	select {
	case <-idle:
		return true
	case <-timer.C:
		cacheLog.Warn("close: calls still inside the space", zap.String("spaceId", r.id))
		return false
	}
}

// Close tears the runtime down in order: calls are refused and the ones
// inside awaited, the sync job and the commonspace close, then the
// attachment, then the storage reference. The cache calls it; a close
// error is logged and not returned, so that the exclusive section that
// took the runtime still runs.
func (r *spaceRuntime) Close() error {
	r.closeOnce.Do(func() {
		if err := r.close(false); err != nil {
			cacheLog.Warn("close space", zap.String("spaceId", r.id), zap.Error(err))
		}
	})
	return nil
}

func (r *spaceRuntime) close(bounded bool) error {
	a := r.app
	r.closing.Store(true)
	// The pass ends before the ctx: its trees are not failed as cancelled.
	if r.ts != nil {
		r.ts.job.abort()
	}
	r.cancel()
	drained := r.seal()
	if r.ts != nil {
		r.ts.job.close()
		r.ts.parkUnfinished()
		a.unregisterTreeSyncer(r.id, r.ts)
	}
	if a.pubsub != nil {
		a.pubsub.CloseSpace(r.id)
	}
	a.noteAuthSpaceClosed(r.id, r.cs)
	if a.global != nil {
		a.global.SpaceUnloaded(r.id)
	}
	err := r.closeSpace(bounded)
	if r.att != nil {
		err = errors.Join(err, r.att.Close(drained))
	}
	if r.storage != nil {
		_ = r.storage.Close(context.Background())
	}
	a.sync.remove(r)
	return err
}

// closeSpace closes the commonspace. The close of a space whose Init
// failed can wait on a network call that ignores its context; bounded
// leaves that close running after initCloseTimeout.
func (r *spaceRuntime) closeSpace(bounded bool) error {
	if !bounded {
		return r.cs.Close()
	}
	done := make(chan error, 1)
	go func() { done <- r.cs.Close() }()
	select {
	case err := <-done:
		return err
	case <-time.After(initCloseTimeout):
		cacheLog.Warn("failed load: space close timed out", zap.String("spaceId", r.id))
		return nil
	}
}

// attachmentCall is one call admitted into a runtime's attachment. ctx
// ends with the caller's ctx and when the runtime starts to close.
type attachmentCall struct {
	SpaceAttachment
	ctx     context.Context
	release func()
}

// runtimeRegistry is the SpaceRegistry of the tree manager and the tree
// syncers: each call resolves the space's runtime and runs in its
// attachment, holding the runtime's close back for the call. A space
// with no runtime is a closing space, never an absent tree.
type runtimeRegistry struct {
	h *spaceSyncHandler
}

func (g runtimeRegistry) call(ctx context.Context, spaceId string) (c attachmentCall, err error) {
	r := g.h.runtime(spaceId)
	if r == nil {
		return c, ErrSpaceClosing
	}
	callCtx, release, err := r.enter(ctx, true)
	if err != nil {
		return c, err
	}
	if r.att == nil {
		release()
		return c, ErrSpaceRegistryUnset
	}
	return attachmentCall{SpaceAttachment: r.att, ctx: callCtx, release: release}, nil
}

func (g runtimeRegistry) GetTree(ctx context.Context, spaceId, treeId string) (objecttree.ObjectTree, error) {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return nil, err
	}
	defer c.release()
	return c.SpaceAttachment.GetTree(c.ctx, treeId)
}

func (g runtimeRegistry) HasTree(ctx context.Context, spaceId, treeId string) (bool, error) {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return false, err
	}
	defer c.release()
	return c.SpaceAttachment.HasTree(c.ctx, treeId)
}

func (g runtimeRegistry) PutTree(ctx context.Context, spaceId string, payload treestorage.TreeStorageCreatePayload) error {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return err
	}
	defer c.release()
	return c.SpaceAttachment.PutTree(c.ctx, payload)
}

func (g runtimeRegistry) MarkTreeDeleted(ctx context.Context, spaceId, treeId string) error {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return err
	}
	defer c.release()
	return c.SpaceAttachment.MarkTreeDeleted(c.ctx, treeId)
}

func (g runtimeRegistry) DeleteTree(ctx context.Context, spaceId, treeId string) error {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return err
	}
	defer c.release()
	return c.SpaceAttachment.DeleteTree(c.ctx, treeId)
}

func (g runtimeRegistry) ShouldPullTree(ctx context.Context, spaceId, treeId string, root *treechangeproto.RawTreeChangeWithId, heads []string) bool {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return false
	}
	defer c.release()
	return c.SpaceAttachment.ShouldPullTree(c.ctx, treeId, root, heads)
}

func (g runtimeRegistry) PullFirst(ctx context.Context, spaceId string) []string {
	c, err := g.call(ctx, spaceId)
	if err != nil {
		return nil
	}
	defer c.release()
	return c.SpaceAttachment.PullFirst(c.ctx)
}

func (g runtimeRegistry) PullFirstTypes(spaceId string) []string {
	c, err := g.call(context.Background(), spaceId)
	if err != nil {
		return nil
	}
	defer c.release()
	return c.SpaceAttachment.PullFirstTypes()
}

func (g runtimeRegistry) ReleaseTree(spaceId, treeId string) {
	r := g.h.runtime(spaceId)
	if r == nil {
		return
	}
	release, err := r.hold(context.Background(), false)
	if err != nil {
		return
	}
	defer release()
	if r.att == nil {
		return
	}
	r.att.ReleaseTree(treeId)
}
