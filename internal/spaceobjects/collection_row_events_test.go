package spaceobjects

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	"github.com/anyproto/any-sync-sdk/space"
)

const rowEventsNotes = "rowev_notes"

var rowEventsUnderP = query.Key{
	Path:   []string{anytype.TypeId, anytype.FieldCollections},
	Filter: query.NewComp(query.CompOpEq, "P"),
}

// rowEventsDB reports the FindId calls on the collections a store opens and its
// commits, and fails the reads and updates a test picks.
type rowEventsDB struct {
	anystore.DB
	onFind      atomic.Pointer[func()]
	onCommit    atomic.Pointer[func()]
	onCommitted atomic.Pointer[func()]
	// onOuterCommit runs like onCommit, for a transaction that is not nested in another.
	onOuterCommit atomic.Pointer[func()]
	// failFind and failUpdate give the error of a FindId or an UpdateId of id, nil to let it through.
	failFind   atomic.Pointer[func(id string) error]
	failUpdate atomic.Pointer[func(id string) error]
	// open counts the write transactions in progress: the outer one and those nested in it.
	open atomic.Int32
}

func (d *rowEventsDB) Collection(ctx context.Context, name string, opts ...anystore.CollectionOptions) (anystore.Collection, error) {
	c, err := d.DB.Collection(ctx, name, opts...)
	if err != nil {
		return nil, err
	}
	return &rowEventsColl{Collection: c, d: d}, nil
}

func (d *rowEventsDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &rowEventsColl{Collection: c, d: d}, nil
}

func (d *rowEventsDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	tx, err := d.DB.WriteTx(ctx)
	if err != nil {
		return nil, err
	}
	return &rowEventsTx{WriteTx: tx, d: d, outer: d.open.Add(1) == 1}, nil
}

type rowEventsTx struct {
	anystore.WriteTx
	d     *rowEventsDB
	outer bool
}

// Commit runs onCommit while the transaction is still open and onCommitted once it is not.
func (t *rowEventsTx) Commit() error {
	if h := t.d.onCommit.Load(); h != nil {
		(*h)()
	}
	if h := t.d.onOuterCommit.Load(); h != nil && t.outer {
		(*h)()
	}
	err := t.WriteTx.Commit()
	t.d.open.Add(-1)
	if h := t.d.onCommitted.Load(); h != nil {
		(*h)()
	}
	return err
}

func (t *rowEventsTx) Rollback() error {
	t.d.open.Add(-1)
	return t.WriteTx.Rollback()
}

type rowEventsColl struct {
	anystore.Collection
	d *rowEventsDB
}

func (c *rowEventsColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if h := c.d.onFind.Load(); h != nil {
		(*h)()
	}
	if h := c.d.failFind.Load(); h != nil {
		if err := (*h)(fmt.Sprint(id)); err != nil {
			return nil, err
		}
	}
	return c.Collection.FindId(ctx, id)
}

func (c *rowEventsColl) UpdateId(ctx context.Context, id any, mod query.Modifier) (anystore.ModifyResult, error) {
	if h := c.d.failUpdate.Load(); h != nil {
		if err := (*h)(fmt.Sprint(id)); err != nil {
			return anystore.ModifyResult{}, err
		}
	}
	return c.Collection.UpdateId(ctx, id, mod)
}

// rowEventsApplied is one notified change of M and its apply sequence.
type rowEventsApplied struct {
	changeId string
	seq      uint64
}

// rowEventsSnapshot is what a subscriber starts from: the ids it holds and the
// committed apply sequence they were read at.
type rowEventsSnapshot struct {
	seq  uint64
	held map[string]bool
}

// rowEventsPass is a member pass that stops ahead of its commit and again ahead
// of its dispatch. A test that ends early releases it.
type rowEventsPass struct {
	t                                     *testing.T
	atCommit, commit, committed, dispatch chan struct{}
	released, done                        chan struct{}
	release                               func()
}

// step resumes the pass when resume is set and waits for its next stop.
func (p *rowEventsPass) step(resume, reached chan struct{}) {
	p.t.Helper()
	if resume != nil {
		select {
		case resume <- struct{}{}:
		case <-p.done:
			require.FailNow(p.t, "the pass ended ahead of its stop")
		}
	}
	select {
	case <-reached:
	case <-p.done:
		require.FailNow(p.t, "the pass ended ahead of its stop")
	}
}

// commitNow lets the pass commit and returns once it stops ahead of its dispatch.
func (p *rowEventsPass) commitNow() {
	p.t.Helper()
	p.step(p.commit, p.committed)
}

func (p *rowEventsPass) finish() {
	select {
	case p.dispatch <- struct{}{}:
	case <-p.done:
	}
	<-p.done
}

// rowEventsEnv is a store on scripted trees: collections P and C, and M filed in C.
type rowEventsEnv struct {
	t    *testing.T
	ctx  context.Context
	st   *Store
	sp   *scriptSpace
	db   *rowEventsDB
	coll anystore.Collection
	ord  string
	seqs map[string]uint64
	// between runs once, after the next change of M commits and before its events go out.
	between func()
	// beforeFlush runs once, after M's next replay and before its pending stamps go out.
	beforeFlush func()
	// applied lists M's notified changes in order.
	applied []rowEventsApplied
}

func newRowEventsEnv(t *testing.T) *rowEventsEnv {
	e := &rowEventsEnv{t: t, ctx: context.Background(), sp: newScriptSpace(), db: &rowEventsDB{}, seqs: map[string]uint64{}}
	raw, err := anystore.Open(e.ctx, filepath.Join(t.TempDir(), "rows.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	e.db.DB = raw
	e.st = NewStore(StoreConfig{DB: e.db, SpaceId: "spaceA", ExtTypes: []handler.Type{{Id: "rowev-type", Name: "Notes", Datasets: []handler.Dataset{{
		Name: rowEventsNotes, HandlerVersion: 1,
		Schema: schema.Dataset{IdRule: schema.IdUser, Fields: []schema.Field{
			{Id: "text", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
		}},
	}}}}})
	require.NoError(t, e.st.EnsureApplySeq(e.ctx))
	_ = e.st.cache.Close(e.ctx)
	e.st.cache = stubCache(e.load)
	t.Cleanup(func() { _ = e.st.Close() })

	e.deliver("P", cpCollectionCreateChange("P", ""))
	e.deliver("C", cpCollectionCreateChange("C", ""))
	e.deliver("M", cpMemberCreateChange("M", "C"))
	e.coll, err = e.st.SharedObjects(e.ctx)
	require.NoError(t, err)
	return e
}

func (e *rowEventsEnv) load(ctx context.Context, id string) (*object.Object, error) {
	tree := e.sp.tree(id)
	ctrl, err := e.st.newController(ctx, id)
	if err != nil {
		return nil, err
	}
	after, afterReplay := e.st.afterApplyFor(), e.st.afterReplayFor()
	obj, err := object.New(object.Config{
		SpaceId: e.st.spaceId, Controller: ctrl, Gate: e.st.gateFor(id, ctrl), WarmGate: e.st.warmGateFor(ctrl),
		CatalogChange: e.st.catalogChangeFor(id),
		AfterReplay: func(ctx context.Context, o *object.Object) {
			if f := e.beforeFlush; f != nil && id == "M" {
				e.beforeFlush = nil
				f()
			}
			afterReplay(ctx, o)
		},
		AfterApply: func(ctx context.Context, o *object.Object, ch *crdt.Change, res *crdt.ApplyResult) {
			if id == "M" {
				e.applied = append(e.applied, rowEventsApplied{changeId: ch.ChangeId, seq: applySeqOf(res)})
				if f := e.between; f != nil {
					e.between = nil
					f()
				}
			}
			after(ctx, o, ch, res)
		},
	}, func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) { return tree, nil })
	if err != nil {
		return nil, err
	}
	return obj, obj.ColdRestore(ctx)
}

func (e *rowEventsEnv) nextOrder() string {
	e.ord = scriptOrderIds.Next(e.ord)
	return e.ord
}

// stage stores ch as id's next change and returns the call that delivers it.
func (e *rowEventsEnv) stage(id string, ch crdt.Change) func() error {
	e.seqs[id]++
	return cpStageAndApply(e.t, e.sp, e.st, id, e.seqs[id], e.nextOrder(), ch)
}

// signLast makes author the signer of id's last staged change.
func (e *rowEventsEnv) signLast(id string, author crypto.PubKey) {
	tr := e.sp.tree(id)
	tr.changesMu.Lock()
	defer tr.changesMu.Unlock()
	tr.changes[len(tr.changes)-1].Identity = author
}

func (e *rowEventsEnv) deliver(id string, ch crdt.Change) {
	e.t.Helper()
	require.NoError(e.t, e.stage(id, ch)())
}

// reparentBetween moves collectionId under P inside the next change of M: after its commit, before its events.
func (e *rowEventsEnv) reparentBetween(collectionId string) {
	run := e.stage(collectionId, cpSetParentChange(collectionId, collectionId+"-move", "P"))
	e.between = func() { assert.NoError(e.t, run()) }
}

// beforeNotification runs f once, ahead of the nth notification of M's changes from now.
func (e *rowEventsEnv) beforeNotification(n int, f func()) {
	var arm func()
	arm = func() {
		if n--; n == 0 {
			f()
			return
		}
		e.between = arm
	}
	e.between = arm
}

// beforeChunkCommit runs f once, inside the commit of the next chunk of changes,
// while its transaction is open.
func (e *rowEventsEnv) beforeChunkCommit(f func()) {
	hook := func() {
		if cpCalledFrom("RunBatch") {
			e.db.onOuterCommit.Store(nil)
			f()
		}
	}
	e.db.onOuterCommit.Store(&hook)
}

// stageBatch stores notes record writes and one objects write per description as
// M's next changes, and returns the call that delivers them as one replay.
func (e *rowEventsEnv) stageBatch(notes int, descriptions ...string) (deliver func() error) {
	for i := range notes {
		deliver = e.stage("M", rowEventsNote(fmt.Sprintf("M-note-%d", i)))
	}
	for i, d := range descriptions {
		deliver = e.stage("M", rowEventsDescribe(fmt.Sprintf("M-describe-%d", i), d))
	}
	return deliver
}

// direct prepares ch as a change M applies outside a replay.
func (e *rowEventsEnv) direct(ch crdt.Change) crdt.Change {
	ch.SpaceId, ch.ObjectId, ch.VersionId = e.st.spaceId, "M", crdt.VersionId(e.nextOrder())
	return ch
}

// applyDirect returns the call that applies ch to M outside a replay.
func (e *rowEventsEnv) applyDirect(ch crdt.Change) func() error {
	e.t.Helper()
	ch = e.direct(ch)
	obj, err := e.st.Get(e.ctx, "M")
	require.NoError(e.t, err)
	return func() error { return obj.ApplyDecoded(e.ctx, ch) }
}

// claimedBatch returns the call that applies changes to M as one batch outside a replay.
func (e *rowEventsEnv) claimedBatch(changes ...crdt.Change) func() error {
	e.t.Helper()
	obj, err := e.st.Get(e.ctx, "M")
	require.NoError(e.t, err)
	items := make([]object.ClaimedChange, len(changes))
	for i, ch := range changes {
		items[i].Change = e.direct(ch)
	}
	return func() error {
		_, err := obj.ApplyClaimedBatch(e.ctx, items)
		return err
	}
}

// startPass runs pass on its own goroutine and returns once it stops ahead of its commit.
func (e *rowEventsEnv) startPass(pass func() error) *rowEventsPass {
	p := &rowEventsPass{
		t: e.t, atCommit: make(chan struct{}), commit: make(chan struct{}), committed: make(chan struct{}),
		dispatch: make(chan struct{}), released: make(chan struct{}), done: make(chan struct{}),
	}
	p.release = sync.OnceFunc(func() { close(p.released) })
	stopAt := func(hook *atomic.Pointer[func()], reached, resume chan struct{}) {
		stop := func() {
			if !cpCalledFrom("refinalizeCollectionMembersLocked") {
				return
			}
			hook.Store(nil)
			select {
			case reached <- struct{}{}:
			case <-p.released:
				return
			}
			select {
			case <-resume:
			case <-p.released:
			case <-time.After(10 * time.Second):
				assert.Fail(e.t, "nothing resumed the stopped pass")
			}
		}
		hook.Store(&stop)
	}
	stopAt(&e.db.onCommit, p.atCommit, p.commit)
	stopAt(&e.db.onCommitted, p.committed, p.dispatch)
	go func() {
		defer close(p.done)
		assert.NoError(e.t, pass())
	}()
	// Runs ahead of the store's close, which waits for the pass.
	e.t.Cleanup(func() {
		e.db.onCommit.Store(nil)
		e.db.onCommitted.Store(nil)
		p.release()
		<-p.done
	})
	p.step(nil, p.atCommit)
	return p
}

func (e *rowEventsEnv) subscribe(scope subscribe.Scope, filter query.Filter) *subscribe.Sub {
	e.t.Helper()
	sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: scope, Filter: filter, MailboxCap: 4096},
		func(yield func(string, *anyenc.Value)) error {
			var find any
			if filter != nil {
				find = filter
			}
			it, err := e.coll.Find(find).Iter(e.ctx)
			if err != nil {
				return err
			}
			for it.Next() {
				d, derr := it.Doc()
				if derr != nil {
					return errors.Join(derr, it.Close())
				}
				id := d.Value().GetString(crdt.IdField)
				if scope.ObjectId == "" || scope.ObjectId == id {
					yield(id, anyencx.Clone(d.Value()))
				}
			}
			return errors.Join(it.Err(), it.Close())
		})
	require.NoError(e.t, err)
	e.t.Cleanup(func() { _ = sub.Close() })
	return sub
}

// subscribeAt opens a shared window on filter and returns the snapshot it starts from.
func (e *rowEventsEnv) subscribeAt(filter query.Filter) (sub *subscribe.Sub, snap rowEventsSnapshot) {
	e.t.Helper()
	snap.held = map[string]bool{}
	sub, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{Shared: true}, Filter: filter, MailboxCap: 4096, SnapshotSeq: &snap.seq},
		func(yield func(string, *anyenc.Value)) (err error) {
			tx, err := e.st.ReadTx(e.ctx)
			if err != nil {
				return err
			}
			defer func() { err = errors.Join(err, tx.Commit()) }()
			if _, snap.seq, err = e.st.CommittedWatermark(tx.Context()); err != nil {
				return err
			}
			it, err := e.coll.Find(filter).Iter(tx.Context())
			if err != nil {
				return err
			}
			for it.Next() {
				d, derr := it.Doc()
				if derr != nil {
					return errors.Join(derr, it.Close())
				}
				id := d.Value().GetString(crdt.IdField)
				snap.held[id] = true
				yield(id, anyencx.Clone(d.Value()))
			}
			return errors.Join(it.Err(), it.Close())
		})
	require.NoError(e.t, err)
	e.t.Cleanup(func() { _ = sub.Close() })
	return sub, snap
}

func (e *rowEventsEnv) underP() int {
	e.t.Helper()
	n, err := e.coll.Find(rowEventsUnderP).Count(e.ctx)
	require.NoError(e.t, err)
	return n
}

func (e *rowEventsEnv) storedRow(id string) *anyenc.Value {
	e.t.Helper()
	doc, err := e.coll.FindId(e.ctx, id)
	require.NoError(e.t, err)
	return anyencx.Clone(doc.Value())
}

func (e *rowEventsEnv) heldNow(filter query.Filter) map[string]bool {
	e.t.Helper()
	held := map[string]bool{}
	it, err := e.coll.Find(filter).Iter(e.ctx)
	require.NoError(e.t, err)
	for it.Next() {
		d, derr := it.Doc()
		require.NoError(e.t, derr)
		held[d.Value().GetString(crdt.IdField)] = true
	}
	require.NoError(e.t, errors.Join(it.Err(), it.Close()))
	return held
}

// countEventReads counts the rows read by id while an event of a change is built
// or delivered. A member pass's own event always reads its row and is not counted.
func (e *rowEventsEnv) countEventReads() *atomic.Int64 {
	var n atomic.Int64
	hook := func() {
		if cpCalledFrom("OnApplyLazy") && !cpCalledFrom("dispatchRefinalizedMembersLocked") {
			n.Add(1)
		}
	}
	e.db.onFind.Store(&hook)
	e.t.Cleanup(func() { e.db.onFind.Store(nil) })
	return &n
}

func (e *rowEventsEnv) seqOf(changeId string) uint64 {
	e.t.Helper()
	i := slices.IndexFunc(e.applied, func(a rowEventsApplied) bool { return a.changeId == changeId })
	require.GreaterOrEqual(e.t, i, 0, "change %s was notified", changeId)
	return e.applied[i].seq
}

// rowEventsMirror is a document kept by applying the ops of M's events.
type rowEventsMirror struct {
	a   anyenc.Arena
	doc *anyenc.Value
}

func (m *rowEventsMirror) apply(ops []space.EventOp) {
	for _, op := range ops {
		if len(op.Path) > 0 {
			m.put(op.Path, op.Type, op.Payload)
			continue
		}
		fields, _ := op.Payload.Object()
		fields.Visit(func(k []byte, v *anyenc.Value) {
			m.put(strings.Split(string(k), "."), op.Type, v)
		})
	}
}

func (m *rowEventsMirror) put(path []string, typ crdt.OpType, v *anyenc.Value) {
	at := m.doc
	for _, seg := range path[:len(path)-1] {
		next := at.Get(seg)
		if next == nil {
			if typ == crdt.OpUnset {
				return
			}
			next = m.a.NewObject()
			at.Set(seg, next)
		}
		at = next
	}
	if typ == crdt.OpUnset {
		at.Del(path[len(path)-1])
		return
	}
	at.Set(path[len(path)-1], anyencx.Clone(v))
}

// rowEventsRemoval is one removal of a row from a window and the event that reported it.
type rowEventsRemoval struct {
	changeId string
	seq      uint64
	reason   space.RemoveReason
}

func rowEventsDescribe(changeId, text string) crdt.Change {
	a := &anyenc.Arena{}
	return crdt.Change{
		ChangeId: changeId, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
		Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString(text)},
		}}},
	}
}

func rowEventsDelete(changeId string) crdt.Change {
	return crdt.Change{
		ChangeId: changeId, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_060,
		Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	}
}

func rowEventsNote(changeId string) crdt.Change {
	a := &anyenc.Arena{}
	return crdt.Change{
		ChangeId: changeId, Dataset: rowEventsNotes, Timestamp: 1_700_000_050,
		Records: []crdt.RecordChange{{Id: "n1", Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{"text"}, Payload: a.NewString("hi")},
		}}},
	}
}

func rowEventsDescriptionIs(v string) query.Filter {
	return query.Key{Path: []string{anytype.TypeId, "description"}, Filter: query.NewComp(query.CompOpEq, v)}
}

// assertNoRowAboveItsEvent checks that no event reports an apply sequence below
// the one its row of M was written at, by a change of M or by a member pass.
func assertNoRowAboveItsEvent(t *testing.T, events []space.SubscriptionEvent) {
	t.Helper()
	for _, ev := range events {
		if ev.ApplySeq == 0 {
			continue
		}
		for _, r := range slices.Concat(ev.Added, ev.Updated) {
			if r.Id == "M" {
				assert.LessOrEqual(t, uint64(r.Doc.GetInt(crdt.ApplySeqField)), ev.ApplySeq, "row of the event of change %q", ev.ChangeId)
			}
		}
	}
}

func heldAfter(held map[string]bool, events []space.SubscriptionEvent) map[string]bool {
	return heldAbove(held, events, 0)
}

// heldAbove folds over held the events a consumer applies that orders them
// against a snapshot read at seq: those that report a higher apply sequence.
func heldAbove(held map[string]bool, events []space.SubscriptionEvent, seq uint64) map[string]bool {
	held = maps.Clone(held)
	for _, ev := range events {
		if ev.ApplySeq > 0 && ev.ApplySeq <= seq {
			continue
		}
		for _, r := range ev.Added {
			held[r.Id] = true
		}
		for _, r := range ev.Removed {
			delete(held, r.Id)
		}
	}
	return held
}

func updatedDescriptions(events []space.SubscriptionEvent) (out []string) {
	for _, ev := range events {
		for _, u := range ev.Updated {
			out = append(out, u.Doc.GetString(anytype.TypeId, "description"))
		}
	}
	return out
}

func removalsOf(id string, events []space.SubscriptionEvent) (n int) {
	for _, ev := range events {
		for _, r := range ev.Removed {
			if r.Id == id {
				n++
			}
		}
	}
	return n
}

func removalsFrom(id string, events []space.SubscriptionEvent) (out []rowEventsRemoval) {
	for _, ev := range events {
		for _, r := range ev.Removed {
			if r.Id == id {
				out = append(out, rowEventsRemoval{changeId: ev.ChangeId, seq: ev.ApplySeq, reason: r.Reason})
			}
		}
	}
	return out
}

// stampEvents counts the events of coalesced stamps: a version and no change id.
func stampEvents(events []space.SubscriptionEvent) (n int) {
	for _, ev := range events {
		if ev.VersionId != "" && ev.ChangeId == "" {
			n++
		}
	}
	return n
}

// rowEventsFields renders the fields of a row that a change's ops carry: all but the `_` ones.
func rowEventsFields(doc *anyenc.Value) map[string]string {
	out := map[string]string{}
	fields, _ := doc.Object()
	fields.Visit(func(k []byte, v *anyenc.Value) {
		if !strings.HasPrefix(string(k), "_") {
			out[string(k)] = v.String()
		}
	})
	return out
}

// goroutineBlockedIn reports whether a goroutine waits for a mutex inside fn.
// buf holds the stacks and grows to fit them.
func goroutineBlockedIn(fn string, buf *[]byte) bool {
	n := runtime.Stack(*buf, true)
	for n == len(*buf) {
		*buf = make([]byte, 2*len(*buf))
		n = runtime.Stack(*buf, true)
	}
	for _, g := range strings.Split(string((*buf)[:n]), "\n\n") {
		if strings.Contains(g, fn) && strings.Contains(g, "sync.(*Mutex).Lock") {
			return true
		}
	}
	return false
}

// M commits a write, its collection moves under P, and only then M's own
// events go out: a window on P's members keeps M.
func TestCollectionRowEvents_LiveWindowKeepsRowReparentedBehindOwnWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
	}{
		{"objects write", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		}},
		{"record write, stamp flushed after the replay", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsNote("M-own"))
		}},
		{"record write, stamp flushed ahead of an objects write of the batch", func(e *rowEventsEnv) func() error {
			e.stage("M", rowEventsNote("M-note"))
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		}},
		{"record write outside a replay", func(e *rowEventsEnv) func() error {
			return e.applyDirect(rowEventsNote("M-own"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			sub := e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP)
			own := tc.own(e)
			e.reparentBetween("C")
			require.NoError(t, own())
			require.Nil(t, e.between, "the reparent ran inside M's change")

			held := heldAfter(map[string]bool{}, sub.Events().GetAll())
			require.NoError(t, sub.Err())
			require.Equal(t, 1, e.underP())
			assert.Equal(t, map[string]bool{"M": true}, held)
		})
	}
}

// M's own change rewrites its collections, a reparent overtakes its event:
// the event's ops carry the same collections as its document, so a consumer
// that mirrors ops ends on the stored row.
func TestCollectionRowEvents_OpsMatchDocBehindAReparent(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("C2", cpCollectionCreateChange("C2", ""))
	sub := e.subscribe(subscribe.Scope{Shared: true}, nil)
	collectionsPath := []string{anytype.TypeId, anytype.FieldCollections}

	a := &anyenc.Arena{}
	own := e.stage("M", crdt.Change{
		ChangeId: "M-own", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
		Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{
			{Type: crdt.OpAddToSet, Path: []string{anytype.TypeId, anytype.FieldDirectCollections}, Payload: a.NewString("C2")},
		}}},
	})
	e.reparentBetween("C")
	require.NoError(t, own())

	var mirrored []string
	opsSeen := 0
	for _, ev := range sub.Events().GetAll() {
		for _, u := range ev.Updated {
			if u.Id != "M" {
				continue
			}
			for _, op := range u.Ops {
				if !slices.Equal(op.Path, collectionsPath) {
					continue
				}
				opsSeen++
				mirrored = cpRowStrings(op.Payload)
				assert.ElementsMatch(t, cpRowStrings(u.Doc, collectionsPath...), mirrored, "ops and document of one record")
			}
		}
	}
	require.NoError(t, sub.Err())
	require.Equal(t, 2, opsSeen, "the pass and M's own change both report the collections")
	assert.ElementsMatch(t, []string{"C", "C2", "P"}, mirrored)
	assert.ElementsMatch(t, cpRowStrings(e.storedRow("M"), collectionsPath...), mirrored)
}

// A pass of a collection M is not in runs while M's batch of 64 changes is
// notified: every event still carries the row of its own change.
func TestCollectionRowEvents_BatchEventsKeepOwnRowsDuringUnrelatedPass(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("X", cpCollectionCreateChange("X", ""))
	e.deliver("N", cpMemberCreateChange("N", "X"))
	sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)

	mt := e.sp.tree("M")
	for i := range object.ReplayBatchChunk {
		e.seqs["M"]++
		putOrderedChange(t, mt, orderedChange{addSeq: e.seqs["M"], orderId: e.nextOrder(), ch: rowEventsDescribe(fmt.Sprintf("M-%d", i), fmt.Sprint(i))})
	}
	e.reparentBetween("X")
	mt.Lock()
	err := e.st.PeekLoaded("M").Update(mt)
	mt.Unlock()
	require.NoError(t, err)
	require.Nil(t, e.between)
	require.Greater(t, e.st.memberPassMaxSeq.Load(), uint64(e.storedRow("M").GetInt(crdt.ApplySeqField)), "the pass wrote after M's batch")
	require.Equal(t, []string{"X", "P"}, cpRowStrings(e.storedRow("N"), anytype.TypeId, anytype.FieldCollections))

	var got []string
	for _, ev := range sub.Events().GetAll() {
		for _, u := range ev.Updated {
			got = append(got, u.Doc.GetString(anytype.TypeId, "description"))
		}
	}
	want := make([]string, object.ReplayBatchChunk)
	for i := range want {
		want[i] = fmt.Sprint(i)
	}
	require.NoError(t, sub.Err())
	assert.Equal(t, want, got)
}

// A pass of M's own collection commits and dispatches in the middle of the
// notifications of M's chunk of 64 objects writes, all captured. The events
// ahead of it keep their own rows; each event behind it reads storage once,
// carries the pass's row and reports its sequence.
func TestCollectionRowEvents_ChunkOvertakenByItsCollectionsPass(t *testing.T) {
	const passAt = 20
	for _, tc := range []struct {
		name        string
		from, to    string
		collections []string
	}{
		{"M joins P", "", "P", []string{"C", "P"}},
		{"M leaves P", "P", "", []string{"C"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			if tc.from != "" {
				e.deliver("C", cpSetParentChange("C", "C-in", tc.from))
			}
			every := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
			underP, snap := e.subscribeAt(rowEventsUnderP)
			reads := e.countEventReads()
			descriptions := make([]string, object.ReplayBatchChunk)
			for i := range descriptions {
				descriptions[i] = fmt.Sprintf("d%d", i)
			}
			own := e.stageBatch(0, descriptions...)
			pass := e.stage("C", cpSetParentChange("C", "C-move", tc.to))
			e.beforeNotification(passAt, func() { assert.NoError(t, pass()) })
			require.NoError(t, own())
			require.Nil(t, e.between)
			passSeq := e.st.memberPassMaxSeq.Load()
			require.Greater(t, passSeq, e.seqOf(fmt.Sprintf("M-describe-%d", object.ReplayBatchChunk-1)), "the pass wrote after the chunk")

			events := every.Events().GetAll()
			var seqs []uint64
			changes := 0
			for _, ev := range events {
				seqs = append(seqs, ev.ApplySeq)
				if ev.VersionId == "" {
					continue
				}
				require.Len(t, ev.Updated, 1)
				doc := ev.Updated[0].Doc
				if changes < passAt-1 {
					assert.Equal(t, e.seqOf(ev.ChangeId), ev.ApplySeq, "change %s", ev.ChangeId)
					assert.Equal(t, descriptions[changes], doc.GetString(anytype.TypeId, "description"))
				} else {
					assert.Equal(t, passSeq, ev.ApplySeq, "change %s", ev.ChangeId)
					assert.Equal(t, passSeq, uint64(doc.GetInt(crdt.ApplySeqField)))
					assert.Equal(t, tc.collections, cpRowStrings(doc, anytype.TypeId, anytype.FieldCollections))
				}
				changes++
			}
			assert.Equal(t, object.ReplayBatchChunk, changes)
			assert.True(t, slices.IsSorted(seqs), "sequences never decrease: %v", seqs)
			assert.EqualValues(t, object.ReplayBatchChunk-(passAt-1), reads.Load())
			assertNoRowAboveItsEvent(t, events)
			require.NoError(t, every.Err())

			events = underP.Events().GetAll()
			now := e.heldNow(rowEventsUnderP)
			assert.Equal(t, now, heldAfter(snap.held, events), "every event")
			assert.Equal(t, now, heldAbove(snap.held, events, snap.seq), "events above the snapshot's sequence")
			require.NoError(t, underP.Err())
		})
	}
}

// M's chunk of objects writes and a reparent of its collection run concurrently,
// with nothing ordering them. A window on P's members that opened before both
// ends on what storage holds, for a consumer that applies every event and for
// one that applies those above its snapshot's sequence.
func TestCollectionRowEvents_ConcurrentReparentStress(t *testing.T) {
	e := newRowEventsEnv(t)
	rng := rand.New(rand.NewPCG(1, 2))
	for round := range 60 {
		sub, snap := e.subscribeAt(rowEventsUnderP)
		var own func() error
		for i := range object.ReplayBatchChunk {
			own = e.stage("M", rowEventsDescribe(fmt.Sprintf("M-%d-%d", round, i), fmt.Sprint(round, i)))
		}
		parent := ""
		if round%2 == 0 {
			parent = "P"
		}
		reparent := e.stage("C", cpSetParentChange("C", fmt.Sprintf("C-%d", round), parent))
		delay := time.Duration(rng.IntN(3000)) * time.Microsecond
		var wg sync.WaitGroup
		wg.Go(func() { assert.NoError(t, own()) })
		wg.Go(func() {
			time.Sleep(delay)
			assert.NoError(t, reparent())
		})
		wg.Wait()

		events := sub.Events().GetAll()
		now := e.heldNow(rowEventsUnderP)
		require.Equal(t, round%2 == 0, now["M"], "round %d", round)
		assert.Equal(t, now, heldAfter(snap.held, events), "round %d, every event", round)
		assert.Equal(t, now, heldAbove(snap.held, events, snap.seq), "round %d, events above the snapshot's sequence", round)
		// A pass's own event keeps the pass's sequence under a newer row.
		assertNoRowAboveItsEvent(t, slices.DeleteFunc(events, func(ev space.SubscriptionEvent) bool { return ev.VersionId == "" }))
		require.NoError(t, sub.Err())
		require.NoError(t, sub.Close())
	}
}

// M is under P. M's change commits, a window on P's members opens, and the pass
// that takes M out of P commits but dispatches only after M's event. M's event
// carries the stored row and reports that row's apply sequence. It keeps a
// version, and the change's id unless it is a replay's stamp event, which has
// none. A consumer that applies only the events above its snapshot's sequence
// ends on what storage holds. The same holds for a row that was not captured:
// no subscriber covered it when its change applied.
func TestCollectionRowEvents_EventBehindACommittedPassReportsTheRowSequence(t *testing.T) {
	objectsWrite := func(e *rowEventsEnv) func() error {
		ch := rowEventsDescribe("M-own", "d")
		ch.TraceIds = []string{"trace-own"}
		return e.stage("M", ch)
	}
	replayedNote := func(e *rowEventsEnv) func() error {
		return e.stage("M", rowEventsNote("M-own"))
	}
	directNote := func(e *rowEventsEnv) func() error {
		ch := rowEventsNote("M-own")
		ch.TraceIds = []string{"trace-own"}
		return e.applyDirect(ch)
	}
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
		// changeId is the change id of the event that carries M's row.
		changeId string
		// uncaptured opens the first subscription once M's change is committed.
		uncaptured bool
	}{
		{"objects write", objectsWrite, "M-own", false},
		{"objects write, row not captured", objectsWrite, "M-own", true},
		{"record write in a replay", replayedNote, "", false},
		{"record write in a replay, row not captured", replayedNote, "", true},
		{"record write outside a replay", directNote, "M-own", false},
		{"record write outside a replay, row not captured", directNote, "M-own", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("C", cpSetParentChange("C", "C-in", "P"))
			var every *subscribe.Sub
			openEvery := func() { every = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
			if !tc.uncaptured {
				openEvery()
			}
			own := tc.own(e)
			version := crdt.VersionId(e.ord)
			away := e.stage("C", cpSetParentChange("C", "C-out", ""))

			var (
				pass *rowEventsPass
				late *subscribe.Sub
				snap rowEventsSnapshot
			)
			e.between = func() {
				if tc.uncaptured {
					openEvery()
				}
				pass = e.startPass(away)
				late, snap = e.subscribeAt(rowEventsUnderP)
				pass.commitNow()
			}
			require.NoError(t, own())
			require.Nil(t, e.between)
			require.True(t, snap.held["M"], "the window opened with M under P")
			passSeq := uint64(e.storedRow("M").GetInt(crdt.ApplySeqField))
			require.Equal(t, e.st.memberPassMaxSeq.Load(), passSeq, "the pass wrote M's row last")
			require.Greater(t, passSeq, snap.seq)
			require.Greater(t, snap.seq, e.seqOf("M-own"), "the snapshot covers M's change")

			var carried []space.SubscriptionEvent
			for _, ev := range every.Events().GetAll() {
				if ev.VersionId != "" {
					carried = append(carried, ev)
				}
			}
			pass.finish()
			require.Len(t, carried, 1, "M's event went out ahead of the pass's")
			require.Len(t, carried[0].Updated, 1)
			assert.Equal(t, tc.changeId, carried[0].ChangeId)
			assert.Equal(t, version, carried[0].VersionId)
			assert.Equal(t, e.st.eventStoreEpoch(e.ctx), carried[0].StoreEpoch)
			if tc.changeId != "" {
				assert.Equal(t, []string{"trace-own"}, carried[0].TraceIds)
			}
			assert.Equal(t, passSeq, carried[0].ApplySeq)
			assert.Equal(t, passSeq, uint64(carried[0].Updated[0].Doc.GetInt(crdt.ApplySeqField)))
			assert.Equal(t, []string{"C"}, cpRowStrings(carried[0].Updated[0].Doc, anytype.TypeId, anytype.FieldCollections))
			require.NoError(t, every.Err())

			events := late.Events().GetAll()
			assert.Equal(t, []rowEventsRemoval{{changeId: tc.changeId, seq: passSeq, reason: space.RemoveFilteredOut}}, removalsFrom("M", events))
			now := e.heldNow(rowEventsUnderP)
			require.False(t, now["M"])
			assert.Equal(t, now, heldAbove(snap.held, events, snap.seq), "events above the snapshot's sequence")
			assert.Equal(t, now, heldAfter(snap.held, events), "every event")
			require.NoError(t, late.Err())
		})
	}
}

// A window opens once M's chunk of two objects writes is committed, so neither
// row was captured: both events carry the chunk's last row, and each keeps its
// own apply sequence, since no later apply unit or pass wrote the row.
func TestCollectionRowEvents_EventOfAChunkKeepsItsSequenceOnTheChunksLastRow(t *testing.T) {
	e := newRowEventsEnv(t)
	own := e.stageBatch(0, "a", "b")
	var sub *subscribe.Sub
	e.between = func() { sub = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
	require.NoError(t, own())
	require.NotNil(t, sub)

	events := sub.Events().GetAll()
	require.Equal(t, []string{"b", "b"}, updatedDescriptions(events))
	assert.Equal(t, e.seqOf("M-describe-0"), events[0].ApplySeq)
	assert.Equal(t, e.seqOf("M-describe-1"), events[1].ApplySeq)
	require.NoError(t, sub.Err())
}

// The stamps of a batch of two record writes outside a replay do the same when
// no row was captured: both carry the row the second write left, each under its
// own apply sequence.
func TestCollectionRowEvents_StampOfABatchKeepsItsSequenceOnTheBatchsLastRow(t *testing.T) {
	e := newRowEventsEnv(t)
	own := e.claimedBatch(rowEventsNote("M-first"), rowEventsNote("M-second"))
	var sub *subscribe.Sub
	e.between = func() { sub = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
	require.NoError(t, own())
	require.NotNil(t, sub)

	events := sub.Events().GetAll()
	require.Len(t, events, 2)
	for _, ev := range events {
		require.Len(t, ev.Updated, 1)
		assert.Equal(t, e.seqOf("M-second"), uint64(ev.Updated[0].Doc.GetInt(crdt.ApplySeqField)))
	}
	assert.Equal(t, e.seqOf("M-first"), events[0].ApplySeq)
	assert.Equal(t, e.seqOf("M-second"), events[1].ApplySeq)
	require.NoError(t, sub.Err())
}

// M is under P and no subscriber covers M when a batch outside a replay applies.
// Ahead of the batch's first notification the windows open and the pass that
// takes M out of P commits; it dispatches after the last. Every event of M
// carries the pass's row and reports its apply sequence, so the sequences a
// window receives never decrease.
func TestCollectionRowEvents_BatchBehindACommittedPassKeepsSequenceOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		batch []crdt.Change
	}{
		{"objects write, record write", []crdt.Change{rowEventsDescribe("M-first", "d"), rowEventsNote("M-second")}},
		{"record write, record write", []crdt.Change{rowEventsNote("M-first"), rowEventsNote("M-second")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("C", cpSetParentChange("C", "C-in", "P"))
			own := e.claimedBatch(tc.batch...)
			away := e.stage("C", cpSetParentChange("C", "C-out", ""))
			var (
				pass  *rowEventsPass
				every *subscribe.Sub
				late  *subscribe.Sub
				snap  rowEventsSnapshot
			)
			e.between = func() {
				every = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
				pass = e.startPass(away)
				late, snap = e.subscribeAt(rowEventsUnderP)
				pass.commitNow()
			}
			require.NoError(t, own())
			require.Nil(t, e.between)
			pass.finish()
			passSeq := uint64(e.storedRow("M").GetInt(crdt.ApplySeqField))
			require.Equal(t, e.st.memberPassMaxSeq.Load(), passSeq, "the pass wrote M's row last")
			require.Greater(t, passSeq, e.seqOf("M-second"))

			var changeIds []string
			for _, ev := range every.Events().GetAll() {
				changeIds = append(changeIds, ev.ChangeId)
				assert.Equal(t, passSeq, ev.ApplySeq, "event of change %q", ev.ChangeId)
				require.Len(t, ev.Updated, 1)
				assert.Equal(t, passSeq, uint64(ev.Updated[0].Doc.GetInt(crdt.ApplySeqField)))
			}
			assert.Equal(t, []string{"M-first", "M-second", ""}, changeIds, "the pass's event is the last")
			require.NoError(t, every.Err())

			events := late.Events().GetAll()
			assert.Equal(t, []rowEventsRemoval{{changeId: "M-first", seq: passSeq, reason: space.RemoveFilteredOut}}, removalsFrom("M", events))
			assert.Equal(t, e.heldNow(rowEventsUnderP), heldAbove(snap.held, events, snap.seq), "events above the snapshot's sequence")
			require.NoError(t, late.Err())
		})
	}
}

// A window opens once M's first chunk of record writes is committed, so the
// chunk's stamp has no captured row, and no member pass runs. Ahead of a change
// of a later apply unit the stamp is not sent: storage holds that change, and
// its own event takes M out of the window, under its change id and sequence. A
// consumer that applies only the events above its snapshot's sequence ends on
// what storage holds.
func TestCollectionRowEvents_UncapturedStampAheadOfAnotherUnit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		descriptions []string
	}{
		{"a single objects write", []string{"a"}},
		{"a chunk of two objects writes", []string{"a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("M", rowEventsDescribe("M-before", "start"))
			own := e.stageBatch(object.ReplayBatchChunk, tc.descriptions...)
			var (
				every, started *subscribe.Sub
				snap           rowEventsSnapshot
			)
			e.between = func() {
				every = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
				started, snap = e.subscribeAt(rowEventsDescriptionIs("start"))
			}
			require.NoError(t, own())
			require.NotNil(t, every)
			require.True(t, snap.held["M"])
			require.Equal(t, e.seqOf(fmt.Sprintf("M-note-%d", object.ReplayBatchChunk-1)), snap.seq, "the snapshot covers the first chunk")

			var want []uint64
			for i := range tc.descriptions {
				want = append(want, e.seqOf(fmt.Sprintf("M-describe-%d", i)))
			}
			events := every.Events().GetAll()
			got := make([]uint64, len(events))
			for i, ev := range events {
				got[i] = ev.ApplySeq
			}
			assert.Equal(t, want, got, "the changes' own events, in order")
			assert.Zero(t, stampEvents(events))
			assertNoRowAboveItsEvent(t, events)
			require.NoError(t, every.Err())

			events = started.Events().GetAll()
			assert.Equal(t, []rowEventsRemoval{{changeId: "M-describe-0", seq: want[0], reason: space.RemoveFilteredOut}}, removalsFrom("M", events))
			now := e.heldNow(rowEventsDescriptionIs("start"))
			require.False(t, now["M"])
			assert.Equal(t, now, heldAbove(snap.held, events, snap.seq), "events above the snapshot's sequence")
			require.NoError(t, started.Err())
		})
	}
}

// A window opens once M's chunk of a record write and two objects writes is
// committed. The record write's stamp, flushed ahead of the chunk's first
// objects write, carries the chunk's last row and keeps its own sequence: the
// row belongs to its own apply unit.
func TestCollectionRowEvents_UncapturedStampAheadOfItsOwnChunk(t *testing.T) {
	e := newRowEventsEnv(t)
	own := e.stageBatch(1, "a", "b")
	var sub *subscribe.Sub
	e.between = func() { sub = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
	require.NoError(t, own())
	require.NotNil(t, sub)

	events := sub.Events().GetAll()
	require.Equal(t, []string{"b", "b", "b"}, updatedDescriptions(events))
	require.Equal(t, 1, stampEvents(events[:1]), "the stamp goes out first")
	got := make([]uint64, len(events))
	for i, ev := range events {
		got[i] = ev.ApplySeq
	}
	assert.Equal(t, []uint64{e.seqOf("M-note-0"), e.seqOf("M-describe-0"), e.seqOf("M-describe-1")}, got)
	require.NoError(t, sub.Err())
}

// A window opens while the transaction of M's first chunk of record writes is
// still open: its snapshot lacks the chunk and no row of it is captured. The
// chunk's stamp is not sent ahead of the next apply unit's objects write, whose
// own event carries the stored row with the stamp's fields. Its ops carry them
// only because that write stamps the row itself: one with no valid timestamp
// reports them in its document alone.
func TestCollectionRowEvents_UncapturedStampBehindASnapshotInsideItsTransaction(t *testing.T) {
	for _, tc := range []struct {
		name      string
		timestamp int64
		inOps     bool
	}{
		{"the change ahead stamps the row", 1_700_000_090, true},
		{"the change ahead does not stamp the row", -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			before := e.storedRow("M").Get("modifiedAt").String()
			e.stageBatch(object.ReplayBatchChunk)
			describe := rowEventsDescribe("M-describe", "a")
			describe.Timestamp = tc.timestamp
			own := e.stage("M", describe)
			var (
				sub  *subscribe.Sub
				snap rowEventsSnapshot
			)
			e.beforeChunkCommit(func() { sub, snap = e.subscribeAt(nil) })
			require.NoError(t, own())
			require.NotNil(t, sub)
			require.Less(t, snap.seq, e.seqOf("M-note-0"), "the snapshot precedes the chunk")

			var updates []space.SubRecord
			for _, ev := range sub.Events().GetAll() {
				require.Equal(t, "M-describe", ev.ChangeId)
				updates = append(updates, ev.Updated...)
			}
			require.Len(t, updates, 1)
			stored := e.storedRow("M")
			require.NotEqual(t, before, stored.Get("modifiedAt").String())
			assert.Equal(t, rowEventsFields(stored), rowEventsFields(updates[0].Doc))
			inOps := slices.ContainsFunc(updates[0].Ops, func(op space.EventOp) bool { return slices.Equal(op.Path, []string{"modifiedAt"}) })
			assert.Equal(t, tc.inOps, inOps)
			require.NoError(t, sub.Err())
		})
	}
}

// A replay queues a stamp in its first chunk and M's collection moves under P
// before the next chunk commits: no event takes M out of P's windows. The stamp
// goes out with the reparented row when its flush follows the replay or runs
// ahead of a change of its own chunk, and not at all ahead of a change of
// another apply unit.
func TestCollectionRowEvents_StampOfEarlierChunkKeepsReparentedRow(t *testing.T) {
	for _, tc := range []struct {
		name         string
		notes        int
		descriptions []string
		stamps       int
	}{
		{"flushed ahead of the next chunk's objects writes", object.ReplayBatchChunk, []string{"a", "b"}, 0},
		{"flushed ahead of a single objects write", object.ReplayBatchChunk, []string{"a"}, 0},
		{"flushed after the replay", object.ReplayBatchChunk + 3, nil, 1},
		{"one chunk", object.ReplayBatchChunk - 2, []string{"a", "b"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			for i := range 4 {
				id := fmt.Sprintf("Z%d", i)
				e.deliver(id, cpMemberCreateChange(id, "P"))
			}
			unbounded := e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP)
			// Two rows sorted by id with no refill: a held row that leaves ends the window.
			// The snapshot reads one row past the limit, which tells the window it is not complete.
			const limit = 2
			bounded, err := e.st.engine.Subscribe(subscribe.SubConfig{
				Scope: subscribe.Scope{Shared: true}, Filter: rowEventsUnderP, Sort: query.MustParseSort(crdt.IdField), Limit: limit, MailboxCap: 4096,
			}, func(yield func(string, *anyenc.Value)) error {
				it, err := e.coll.Find(rowEventsUnderP).Sort(crdt.IdField).Limit(limit + 1).Iter(e.ctx)
				if err != nil {
					return err
				}
				for it.Next() {
					d, derr := it.Doc()
					if derr != nil {
						return errors.Join(derr, it.Close())
					}
					yield(d.Value().GetString(crdt.IdField), anyencx.Clone(d.Value()))
				}
				return errors.Join(it.Err(), it.Close())
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = bounded.Close() })

			own := e.stageBatch(tc.notes, tc.descriptions...)
			e.reparentBetween("C")
			require.NoError(t, own())
			require.Nil(t, e.between)

			events := unbounded.Events().GetAll()
			assert.Zero(t, removalsOf("M", events))
			assert.True(t, heldAfter(map[string]bool{}, events)["M"])
			assert.Equal(t, tc.stamps, stampEvents(events))
			assertNoRowAboveItsEvent(t, events)
			require.NoError(t, unbounded.Err())
			assert.NoError(t, bounded.Err())
		})
	}
}

// A stamp of M's first chunk is pending, a member pass commits and dispatches
// ahead of a notification of M, and a change of a later apply unit takes M out
// of a window: the window loses M once, in that change's own event, under its
// change id and apply sequence. When the pass runs once that change is
// committed and writes M's row, the pass's event, which goes out first, reports
// the removal under the pass's sequence. A window opened after the pass and
// still holding M sees the same. No stamp event goes out, and no event reports
// a sequence below the one its row was written at.
func TestCollectionRowEvents_RemovalBehindAPendingStampIsTheChangesOwn(t *testing.T) {
	for _, tc := range []struct {
		name         string
		descriptions []string
		// passAt is the notification of M the pass runs ahead of.
		passAt int
	}{
		{"change of the next chunk, pass between the chunks", []string{"a", "c"}, 1},
		{"change of the next chunk, pass after it commits", []string{"a", "c"}, object.ReplayBatchChunk + 1},
		{"single change, pass ahead of it", []string{"a"}, 1},
	} {
		for _, collection := range []string{"X", "C"} {
			t.Run(tc.name+", "+collection+" reparented", func(t *testing.T) {
				e := newRowEventsEnv(t)
				e.deliver("X", cpCollectionCreateChange("X", ""))
				e.deliver("N", cpMemberCreateChange("N", "X"))
				e.deliver("M", rowEventsDescribe("M-before", "b"))
				every := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
				first := e.subscribe(subscribe.Scope{Shared: true}, rowEventsDescriptionIs("b"))
				var late *subscribe.Sub

				own := e.stageBatch(object.ReplayBatchChunk, tc.descriptions...)
				reparent := e.stage(collection, cpSetParentChange(collection, collection+"-move", "P"))
				e.beforeNotification(tc.passAt, func() {
					assert.NoError(t, reparent())
					late = e.subscribe(subscribe.Scope{Shared: true}, rowEventsDescriptionIs("b"))
				})
				require.NoError(t, own())
				require.Nil(t, e.between)
				passSeq := e.st.memberPassMaxSeq.Load()
				require.Greater(t, passSeq, e.seqOf(fmt.Sprintf("M-note-%d", object.ReplayBatchChunk-1)), "the pass ran after the stamp")

				afterCommit := tc.passAt > object.ReplayBatchChunk
				removal := rowEventsRemoval{changeId: "M-describe-0", seq: e.seqOf("M-describe-0"), reason: space.RemoveFilteredOut}
				if afterCommit && collection == "C" {
					// The pass writes M's row over the committed chunk and reports it under its own sequence.
					removal = rowEventsRemoval{seq: passSeq, reason: space.RemoveFilteredOut}
				}
				events := first.Events().GetAll()
				assert.Equal(t, []rowEventsRemoval{removal}, removalsFrom("M", events))
				assertNoRowAboveItsEvent(t, events)
				require.NoError(t, first.Err())

				events = late.Events().GetAll()
				if afterCommit {
					// Opened on the committed chunk: it never holds M.
					assert.Empty(t, events)
				} else {
					assert.Equal(t, []rowEventsRemoval{removal}, removalsFrom("M", events))
				}
				assertNoRowAboveItsEvent(t, events)
				require.NoError(t, late.Err())

				events = every.Events().GetAll()
				assert.Zero(t, stampEvents(events))
				assertNoRowAboveItsEvent(t, events)
				require.NoError(t, every.Err())
			})
		}
	}
}

// A pending stamp flushed ahead of a change of another apply unit is sent only
// with a captured row that no member pass can have written after: not when the
// row was not captured or when a pass took a sequence since the stamp. A pass does not write the rows
// of another shared dataset. Ahead of a change of the chunk that last queued it,
// and after the replay, the stamp is sent.
func TestCollectionRowEvents_PendingStampAheadOfAnotherUnit(t *testing.T) {
	const earlier, chunk = 5, 9
	type stampCase struct {
		name                     string
		queuedBy, flushedIn      uint64
		aheadOfChange, passSince bool
		// uncaptured drops the stamp's row.
		uncaptured bool
		dataset    string
		sent       bool
	}
	for _, tc := range []stampCase{
		{name: "single change after a single change", aheadOfChange: true, passSince: true},
		{name: "single change after a chunk", queuedBy: earlier, aheadOfChange: true, passSince: true},
		{name: "chunk after a single change", flushedIn: chunk, aheadOfChange: true, passSince: true},
		{name: "chunk after an earlier chunk", queuedBy: earlier, flushedIn: chunk, aheadOfChange: true, passSince: true},
		{name: "change of the stamp's chunk", queuedBy: chunk, flushedIn: chunk, aheadOfChange: true, passSince: true, sent: true},
		{name: "after the replay", queuedBy: earlier, passSince: true, sent: true},
		{name: "another unit, no pass since", queuedBy: earlier, flushedIn: chunk, aheadOfChange: true, sent: true},
		{name: "another unit, row not captured", queuedBy: earlier, flushedIn: chunk, aheadOfChange: true, uncaptured: true},
		{name: "change of the stamp's chunk, row not captured", queuedBy: chunk, flushedIn: chunk, aheadOfChange: true, uncaptured: true, sent: true},
		{name: "after the replay, row not captured", queuedBy: earlier, uncaptured: true, sent: true},
		{name: "another unit, pass since, another shared dataset", queuedBy: earlier, flushedIn: chunk, aheadOfChange: true, passSince: true, dataset: rowEventsNotes, sent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("M", rowEventsDescribe("M-before", "b"))
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(t, err)
			row := e.storedRow("M")
			seq := uint64(row.GetInt(crdt.ApplySeqField))
			require.Zero(t, e.st.memberPassMaxSeq.Load(), "no pass wrote a row")
			if tc.passSince {
				e.st.memberPassMaxSeq.Store(seq + 1)
			}
			dataset := cmp.Or(tc.dataset, properties.Dataset)
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: dataset}, nil)
			entry := pendingStampEntry{
				versionId: "v", applySeq: seq, batchSeq: tc.queuedBy,
				stamp: crdt.ObjectStamp{
					Dataset: dataset, RowId: "M", PostDoc: row,
					Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"modifiedAt"}}},
				},
			}
			if tc.uncaptured {
				entry.stamp.PostDoc = nil
			}

			e.st.emitCoalescedStampEntries(e.ctx, coalescedStampBatch{
				ctrl: obj.Controller(), source: obj, objectId: "M", batchSeq: tc.flushedIn, aheadOfChange: tc.aheadOfChange,
				entries: []pendingStampEntry{entry},
			})
			assert.Equal(t, tc.sent, stampEvents(sub.Events().GetAll()) == 1)
			require.NoError(t, sub.Err())
		})
	}
}

// Ahead of a change of another apply unit and with no pass since, a stamp is
// sent with its captured row and never compares it against storage: the mark
// was read once for the decision, and a second read could see a pass that
// committed in between and take the stored row, which holds the change ahead.
// The captured row here carries no apply sequence, which a stored row always
// has, so that a second comparison would read storage.
func TestCollectionRowEvents_PendingStampAheadOfAnotherUnitKeepsCapturedRow(t *testing.T) {
	e := newRowEventsEnv(t)
	obj, err := e.st.Get(e.ctx, "M")
	require.NoError(t, err)
	captured := e.storedRow("M")
	seq := uint64(captured.GetInt(crdt.ApplySeqField))
	require.LessOrEqual(t, e.st.memberPassMaxSeq.Load(), seq)
	captured.Del(crdt.ApplySeqField)
	captured.Get(anytype.TypeId).Set("description", (&anyenc.Arena{}).NewString("captured"))
	sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
	reads := e.countEventReads()

	e.st.emitCoalescedStampEntries(e.ctx, coalescedStampBatch{
		ctrl: obj.Controller(), source: obj, objectId: "M", aheadOfChange: true,
		entries: []pendingStampEntry{{
			versionId: "v", applySeq: seq,
			stamp: crdt.ObjectStamp{
				Dataset: properties.Dataset, RowId: "M", PostDoc: captured,
				Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"modifiedAt"}}},
			},
		}},
	})
	assert.Equal(t, []string{"captured"}, updatedDescriptions(sub.Events().GetAll()))
	assert.Zero(t, reads.Load())
	require.NoError(t, sub.Err())
}

// With no member pass a stamp of an earlier chunk carries its own row, and no event reads storage.
func TestCollectionRowEvents_StampOfEarlierChunkKeepsOwnRowWithoutAPass(t *testing.T) {
	e := newRowEventsEnv(t)
	sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
	reads := e.countEventReads()
	require.NoError(t, e.stageBatch(object.ReplayBatchChunk, "a", "b")())
	events := sub.Events().GetAll()
	assert.Equal(t, []string{"", "a", "b"}, updatedDescriptions(events))
	assert.Equal(t, 1, stampEvents(events))
	assertNoRowAboveItsEvent(t, events)
	assert.Zero(t, reads.Load())
	require.NoError(t, sub.Err())
}

// A stamp of M's first chunk is pending when a single change deletes M's row, and
// M's collection moved under P in between: the window gains M from the pass,
// loses it once as deleted in the delete's own event, and never receives the
// tombstone as a row.
func TestCollectionRowEvents_DeleteBehindAPendingStamp(t *testing.T) {
	e := newRowEventsEnv(t)
	sub := e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP)
	e.stageBatch(object.ReplayBatchChunk)
	own := e.stage("M", rowEventsDelete("M-delete"))
	e.reparentBetween("C")
	require.NoError(t, own())
	require.Nil(t, e.between)
	require.NotNil(t, e.storedRow("M").Get(crdt.DeletedAtField))

	events := sub.Events().GetAll()
	var log []string
	for _, ev := range events {
		for _, r := range ev.Added {
			log = append(log, "added")
			assert.Nil(t, r.Doc.Get(crdt.DeletedAtField))
		}
		for _, r := range ev.Updated {
			log = append(log, "updated")
			assert.Nil(t, r.Doc.Get(crdt.DeletedAtField))
		}
		for range ev.Removed {
			log = append(log, "removed")
		}
	}
	assert.Equal(t, []string{"added", "removed"}, log)
	assert.Equal(t, []rowEventsRemoval{{changeId: "M-delete", seq: e.seqOf("M-delete"), reason: space.RemoveDeleted}}, removalsFrom("M", events))
	require.NoError(t, sub.Err())
}

// Windows open while the transaction of M's changes is still open, so no row of
// them is captured, and a later change deletes M. The window on P's members
// loses M once, as deleted: in the delete's own event, or in the event of an
// objects write of the delete's apply unit, which finds the row gone first. No
// event carries the tombstone as a row.
func TestCollectionRowEvents_DeleteBehindAnUncapturedRow(t *testing.T) {
	staged := func(notes int, changes ...crdt.Change) func(e *rowEventsEnv) func() error {
		return func(e *rowEventsEnv) func() error {
			own := e.stageBatch(notes)
			for _, ch := range changes {
				own = e.stage("M", ch)
			}
			return own
		}
	}
	claimed := func(changes ...crdt.Change) func(e *rowEventsEnv) func() error {
		return func(e *rowEventsEnv) func() error { return e.claimedBatch(changes...) }
	}
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
		// removedBy is the change whose event takes M out of the window.
		removedBy string
	}{
		{"objects write and delete, one batch", claimed(rowEventsDescribe("M-describe", "d"), rowEventsDelete("M-delete")), "M-describe"},
		{"record write and delete, one batch", claimed(rowEventsNote("M-note"), rowEventsDelete("M-delete")), "M-delete"},
		{"objects write and delete, one chunk", staged(0, rowEventsDescribe("M-describe", "d"), rowEventsDelete("M-delete")), "M-describe"},
		{"record write and delete, one chunk", staged(1, rowEventsDelete("M-delete")), "M-delete"},
		{"record writes, delete in the next apply unit", staged(object.ReplayBatchChunk, rowEventsDelete("M-delete")), "M-delete"},
		{"record writes, objects write and delete in the next chunk", staged(object.ReplayBatchChunk, rowEventsDescribe("M-describe", "d"), rowEventsDelete("M-delete")), "M-delete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("C", cpSetParentChange("C", "C-in", "P"))
			own := tc.own(e)
			var (
				every, underP *subscribe.Sub
				snap          rowEventsSnapshot
			)
			e.beforeChunkCommit(func() {
				every = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
				underP, snap = e.subscribeAt(rowEventsUnderP)
			})
			require.NoError(t, own())
			require.NotNil(t, every)
			require.True(t, snap.held["M"])
			require.NotNil(t, e.storedRow("M").Get(crdt.DeletedAtField))

			events := underP.Events().GetAll()
			removal := rowEventsRemoval{changeId: tc.removedBy, seq: e.seqOf(tc.removedBy), reason: space.RemoveDeleted}
			assert.Equal(t, []rowEventsRemoval{removal}, removalsFrom("M", events))
			assert.Equal(t, e.heldNow(rowEventsUnderP), heldAbove(snap.held, events, snap.seq), "events above the snapshot's sequence")
			require.NoError(t, underP.Err())

			events = every.Events().GetAll()
			for _, ev := range events {
				for _, r := range slices.Concat(ev.Added, ev.Updated) {
					assert.Nil(t, r.Doc.Get(crdt.DeletedAtField), "event of change %q", ev.ChangeId)
				}
			}
			assert.Equal(t, []rowEventsRemoval{removal}, removalsFrom("M", events))
			require.NoError(t, every.Err())
		})
	}
}

// A stamp of M's first chunk is pending, a member pass runs, and a later apply
// unit writes M's row: no stamp event goes out, and the ops of that write's own
// event carry its own modifiedAt and modifiedBy, so a consumer that mirrors ops
// ends on the same document as one that takes Doc.
func TestCollectionRowEvents_OpsReproduceDocWhenAStampIsNotSent(t *testing.T) {
	for _, tc := range []struct {
		name         string
		descriptions []string
	}{
		{"single objects write", []string{"a"}},
		{"objects writes of the next chunk", []string{"a", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("X", cpCollectionCreateChange("X", ""))
			e.deliver("N", cpMemberCreateChange("N", "X"))
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
			mirror := &rowEventsMirror{doc: e.storedRow("M")}
			before := mirror.doc.Get("modifiedAt").String()

			own := e.stageBatch(object.ReplayBatchChunk)
			var authors []string
			for i, d := range tc.descriptions {
				_, author, err := crypto.GenerateRandomEd25519KeyPair()
				require.NoError(t, err)
				authors = append(authors, author.Account())
				ch := rowEventsDescribe(fmt.Sprintf("M-describe-%d", i), d)
				ch.Timestamp += int64(i + 1)
				own = e.stage("M", ch)
				e.signLast("M", author)
			}
			e.reparentBetween("X")
			require.NoError(t, own())
			require.Nil(t, e.between)

			events := sub.Events().GetAll()
			require.Zero(t, stampEvents(events))
			require.Len(t, events, len(tc.descriptions))
			for i, ev := range events {
				require.Len(t, ev.Updated, 1)
				mirror.apply(ev.Updated[0].Ops)
				assert.Equal(t, authors[i], mirror.doc.GetString("modifiedBy"), "change %s", ev.ChangeId)
				assert.Equal(t, rowEventsFields(ev.Updated[0].Doc), rowEventsFields(mirror.doc), "change %s", ev.ChangeId)
			}
			assert.Equal(t, rowEventsFields(e.storedRow("M")), rowEventsFields(mirror.doc))
			assert.NotEqual(t, before, mirror.doc.Get("modifiedAt").String())
			require.NoError(t, sub.Err())
		})
	}
}

// A batch outside a replay applies a record write and then an objects write
// with a later timestamp. The record write's stamp carries the row the objects
// write left, read from storage: when no row was captured, and when a member
// pass wrote the row since. Its ops report that row's modifiedAt, not the
// stamp's own.
func TestCollectionRowEvents_StampOpsFollowTheRowItCarries(t *testing.T) {
	for _, captured := range []bool{false, true} {
		t.Run(fmt.Sprintf("captured %t", captured), func(t *testing.T) {
			e := newRowEventsEnv(t)
			note, describe := rowEventsNote("M-note"), rowEventsDescribe("M-describe", "d")
			note.Timestamp, describe.Timestamp = 1_700_000_100, 1_700_000_200
			own := e.claimedBatch(note, describe)
			var sub *subscribe.Sub
			open := func() { sub = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
			if captured {
				open()
				e.reparentBetween("C")
			} else {
				e.between = open
			}
			require.NoError(t, own())
			require.NotNil(t, sub)

			var stamp []space.SubRecord
			for _, ev := range sub.Events().GetAll() {
				if ev.ChangeId == "M-note" {
					stamp = append(stamp, ev.Updated...)
				}
			}
			require.Len(t, stamp, 1)
			stored := e.storedRow("M").Get("modifiedAt").String()
			require.Equal(t, stored, stamp[0].Doc.Get("modifiedAt").String(), "the stamp carries the stored row")
			mirror := &rowEventsMirror{doc: (&anyenc.Arena{}).NewObject()}
			mirror.apply(stamp[0].Ops)
			require.NotNil(t, mirror.doc.Get("modifiedAt"))
			assert.Equal(t, stored, mirror.doc.Get("modifiedAt").String())
			require.NoError(t, sub.Err())
		})
	}
}

// A stamp queued in M's first chunk is queued again by a record write of the next
// chunk, and a collection M is not in is reparented once that chunk commits: the
// stamp belongs to the later chunk and goes out ahead of its objects write, with
// the row as the record write left it.
func TestCollectionRowEvents_StampQueuedAgainBelongsToTheLaterChunk(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("X", cpCollectionCreateChange("X", ""))
	e.deliver("N", cpMemberCreateChange("N", "X"))
	sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
	own := e.stageBatch(object.ReplayBatchChunk+1, "later")
	reparent := e.stage("X", cpSetParentChange("X", "X-move", "P"))
	e.beforeNotification(object.ReplayBatchChunk+1, func() { assert.NoError(t, reparent()) })
	require.NoError(t, own())
	require.Nil(t, e.between)
	require.Greater(t, e.st.memberPassMaxSeq.Load(), e.seqOf("M-describe-0"), "the pass wrote after M's second chunk")

	events := sub.Events().GetAll()
	assert.Equal(t, []string{"", "later"}, updatedDescriptions(events))
	assert.Equal(t, 1, stampEvents(events))
	assertNoRowAboveItsEvent(t, events)
	require.NoError(t, sub.Err())
}

// M's chunk is a record write and an objects write, and a collection M is not in
// is reparented before the chunk's notifications: the stamp of the record write
// still carries the row as that write left it.
func TestCollectionRowEvents_StampKeepsOwnRowDuringUnrelatedPass(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
	}{
		{"replay batch", func(e *rowEventsEnv) func() error { return e.stageBatch(1, "later") }},
		{"claimed batch", func(e *rowEventsEnv) func() error {
			return e.claimedBatch(rowEventsNote("M-note"), rowEventsDescribe("M-describe", "later"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("X", cpCollectionCreateChange("X", ""))
			e.deliver("N", cpMemberCreateChange("N", "X"))
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
			run := tc.own(e)
			e.reparentBetween("X")
			require.NoError(t, run())
			require.Nil(t, e.between)
			require.Greater(t, e.st.memberPassMaxSeq.Load(), uint64(e.storedRow("M").GetInt(crdt.ApplySeqField)), "the pass wrote after M's chunk")

			events := sub.Events().GetAll()
			assert.Equal(t, []string{"", "later"}, updatedDescriptions(events))
			assertNoRowAboveItsEvent(t, events)
			require.NoError(t, sub.Err())
		})
	}
}

// Every stored read an event makes for a captured row runs inside the engine's
// dispatch, under its lock.
func TestCollectionRowEvents_StoredRowReadUnderEngineLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
	}{
		{"objects write", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		}},
		{"stamp flushed after the replay", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsNote("M-own"))
		}},
		{"stamp flushed ahead of an objects write", func(e *rowEventsEnv) func() error {
			return e.stageBatch(1, "d")
		}},
		{"stamp outside a replay", func(e *rowEventsEnv) func() error {
			return e.applyDirect(rowEventsNote("M-own"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP)
			var locked, unlocked atomic.Int64
			hook := func() {
				switch {
				case !cpCalledFrom("resolvePostDoc"):
				case cpCalledFrom("OnApplyLazy"):
					locked.Add(1)
				default:
					unlocked.Add(1)
				}
			}
			run := tc.own(e)
			e.reparentBetween("C")
			e.db.onFind.Store(&hook)
			err := run()
			e.db.onFind.Store(nil)
			require.NoError(t, err)
			assert.Positive(t, locked.Load())
			assert.Zero(t, unlocked.Load())
		})
	}
}

// An event of M waits for the engine's lock while a pass of M's collection
// commits: the event compares against the mark as it is under the lock. It
// carries the pass's row and reports the pass's apply sequence, and a stamp of
// an earlier chunk is not sent.
func TestCollectionRowEvents_MarkLoadedUnderEngineLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arm stages M's changes, puts hold ahead of the first event of the case and returns the delivery.
		arm func(e *rowEventsEnv, hold func()) func() error
		// versioned and stamps count the events of M's row that carry a version, and the coalesced stamps among them.
		versioned, stamps int
	}{
		{"objects write", func(e *rowEventsEnv, hold func()) func() error {
			e.between = hold
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		}, 1, 0},
		{"stamp outside a replay", func(e *rowEventsEnv, hold func()) func() error {
			// The record write loses to a newer one that carries no timestamp: it
			// stamps M's row and has no event of its own to take the lock first.
			own, newer := e.direct(rowEventsNote("M-own")), e.direct(rowEventsNote("M-newer"))
			own.Records[0].Upsert, newer.Timestamp = false, 0
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(e.t, err)
			require.NoError(e.t, obj.ApplyDecoded(e.ctx, newer))
			e.between = hold
			return func() error { return obj.ApplyDecoded(e.ctx, own) }
		}, 1, 0},
		{"stamp flushed after the replay", func(e *rowEventsEnv, hold func()) func() error {
			e.beforeFlush = hold
			return e.stage("M", rowEventsNote("M-own"))
		}, 1, 1},
		{"stamp flushed ahead of an objects write of its chunk", func(e *rowEventsEnv, hold func()) func() error {
			e.beforeNotification(2, hold)
			return e.stageBatch(1, "d")
		}, 2, 1},
		{"stamp of an earlier chunk ahead of an objects write", func(e *rowEventsEnv, hold func()) func() error {
			e.beforeNotification(object.ReplayBatchChunk+1, hold)
			return e.stageBatch(object.ReplayBatchChunk, "a", "c")
		}, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			held, released, passDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var (
				holder       *subscribe.Sub
				started      bool
				passStarted  bool
				stacks       = make([]byte, 64<<10)
				blocked      = func() bool { return goroutineBlockedIn("(*Engine).OnApplyLazy", &stacks) }
				memberUnderP = func() bool {
					n, err := e.coll.Find(rowEventsUnderP).Count(e.ctx)
					return err == nil && n == 1
				}
			)
			// hold takes the engine's lock in a snapshot callback and keeps it until the
			// caller's next event waits for it and the pass commits.
			hold := func() {
				started = true
				go func() {
					defer close(released)
					var err error
					holder, err = e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{Shared: true}}, func(func(string, *anyenc.Value)) error {
						close(held)
						assert.Eventually(t, blocked, 5*time.Second, 5*time.Millisecond)
						e.st.collectionParentsMu.Lock()
						e.st.collectionParents["C"] = "P"
						e.st.collectionParentsMu.Unlock()
						passStarted = true
						go func() {
							defer close(passDone)
							e.st.refinalizeCollectionMembers(e.ctx, "C")
						}()
						assert.Eventually(t, memberUnderP, 5*time.Second, 5*time.Millisecond)
						return nil
					})
					assert.NoError(t, err)
				}()
				select {
				case <-held:
				case <-released:
				}
			}
			// Runs ahead of the store's close: the holder and the pass end first.
			t.Cleanup(func() {
				if !started {
					return
				}
				<-released
				if passStarted {
					<-passDone
				}
				if holder != nil {
					_ = holder.Close()
				}
			})
			own := tc.arm(e, hold)
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
			require.NoError(t, own())
			require.True(t, started, "the hold ran")
			<-released
			require.True(t, passStarted, "the pass ran")
			<-passDone

			events := sub.Events().GetAll()
			passSeq := e.st.memberPassMaxSeq.Load()
			versioned := 0
			for _, ev := range events {
				if ev.VersionId == "" {
					continue
				}
				for _, u := range ev.Updated {
					versioned++
					assert.Equal(t, []string{"C", "P"}, cpRowStrings(u.Doc, anytype.TypeId, anytype.FieldCollections), "change %q", ev.ChangeId)
					assert.Equal(t, passSeq, uint64(u.Doc.GetInt(crdt.ApplySeqField)), "change %q", ev.ChangeId)
					assert.Equal(t, passSeq, ev.ApplySeq, "change %q", ev.ChangeId)
				}
			}
			assert.Equal(t, tc.versioned, versioned)
			assert.Equal(t, tc.stamps, stampEvents(events))
			require.NoError(t, sub.Err())
		})
	}
}

// An event reads the stored row only when a member pass took an apply
// sequence above its captured row, and then once for all subscribers.
func TestCollectionRowEvents_StoredRowReadOnlyBehindAMemberPass(t *testing.T) {
	e := newRowEventsEnv(t)
	subs := []*subscribe.Sub{
		e.subscribe(subscribe.Scope{Shared: true}, nil),
		e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP),
		e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil),
	}
	reads := e.countEventReads()
	events := func() (n int) {
		for _, sub := range subs {
			n += len(sub.Events().GetAll())
		}
		return n
	}

	e.deliver("M", rowEventsDescribe("M-1", "one"))
	e.deliver("M", rowEventsNote("M-2"))
	assert.Positive(t, events())
	assert.Zero(t, reads.Load(), "no member pass yet")

	// A pass that started before M's row was captured does not make the event read.
	e.deliver("C", cpSetParentChange("C", "C-early", "P"))
	require.Positive(t, e.st.memberPassMaxSeq.Load())
	events()
	e.deliver("M", rowEventsDescribe("M-3", "three"))
	e.deliver("M", rowEventsNote("M-4"))
	assert.Positive(t, events())
	assert.Zero(t, reads.Load(), "the pass is older than the captured rows")

	// A pass that overtakes M's event: one read, whatever the number of subscribers.
	own := e.stage("M", rowEventsDescribe("M-5", "five"))
	run := e.stage("C", cpSetParentChange("C", "C-late", ""))
	e.between = func() { assert.NoError(t, run()) }
	require.NoError(t, own())
	assert.Positive(t, events())
	assert.EqualValues(t, 1, reads.Load())
	for _, sub := range subs {
		require.NoError(t, sub.Err())
	}
}

// An objects change with two records writes one row: behind a member pass its
// event reads storage once, and the ops of both records follow that row.
func TestCollectionRowEvents_TwoRecordChangeReadsItsRowOnce(t *testing.T) {
	e := newRowEventsEnv(t)
	sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
	reads := e.countEventReads()
	a := &anyenc.Arena{}
	ch := rowEventsDescribe("M-own", "d")
	ch.Records = append(ch.Records, crdt.RecordChange{Id: "M", Ops: []crdt.Op{
		{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("n")},
	}})
	own := e.stage("M", ch)
	e.reparentBetween("C")
	require.NoError(t, own())
	require.Nil(t, e.between)

	var updates []space.SubRecord
	for _, ev := range sub.Events().GetAll() {
		if ev.ChangeId == "M-own" {
			updates = append(updates, ev.Updated...)
		}
	}
	require.Len(t, updates, 1)
	stored := e.storedRow("M")
	require.Equal(t, "n", stored.GetString(anytype.TypeId, "name"))
	assert.Equal(t, rowEventsFields(stored), rowEventsFields(updates[0].Doc))
	mirror := &rowEventsMirror{doc: (&anyenc.Arena{}).NewObject()}
	mirror.apply(updates[0].Ops)
	assert.Equal(t, "d", mirror.doc.GetString(anytype.TypeId, "description"))
	assert.Equal(t, "n", mirror.doc.GetString(anytype.TypeId, "name"))
	assert.EqualValues(t, 1, reads.Load())
	require.NoError(t, sub.Err())
}

// rowEventsMove takes M out of C and files it under C2, in two records.
func rowEventsMove(changeId string) crdt.Change {
	a := &anyenc.Arena{}
	path := []string{anytype.TypeId, anytype.FieldDirectCollections}
	return crdt.Change{
		ChangeId: changeId, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
		Records: []crdt.RecordChange{
			{Id: "M", Ops: []crdt.Op{{Type: crdt.OpPull, Path: path, Payload: a.NewString("C")}}},
			{Id: "M", Ops: []crdt.Op{{Type: crdt.OpAddToSet, Path: path, Payload: a.NewString("C2")}}},
		},
	}
}

// A change of two records of the objects row sends one row: every projected op
// holds the value of the document the event carries.
func TestCollectionRowEvents_TwoRecordChangeOfTheRowProjectsOneRow(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("C2", cpCollectionCreateChange("C2", "P"))
	e.deliver("C", cpSetParentChange("C", "C-in", "P"))
	sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
	require.NoError(t, e.stage("M", rowEventsMove("M-move"))())

	events := sub.Events().GetAll()
	require.Len(t, events, 1)
	require.Len(t, events[0].Updated, 1)
	u := events[0].Updated[0]
	sets := 0
	for _, op := range u.Ops {
		if op.Type == crdt.OpSet && len(op.Path) > 0 {
			sets++
			assert.Equal(t, u.Doc.Get(op.Path...).String(), op.Payload.String(), "op %v", op.Path)
		}
	}
	assert.NotZero(t, sets)
	require.NoError(t, sub.Err())
}

// M stays under P through such a change: a window past an offset keeps it.
func TestCollectionRowEvents_TwoRecordChangeOfTheRowKeepsAnOffsetWindow(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("C2", cpCollectionCreateChange("C2", "P"))
	e.deliver("C", cpSetParentChange("C", "C-in", "P"))
	for _, id := range []string{"A0", "Z0", "Z1"} {
		e.deliver(id, cpMemberCreateChange(id, "P"))
	}
	const limit, offset = 2, 1
	var window []string
	sub, err := e.st.engine.Subscribe(subscribe.SubConfig{
		Scope: subscribe.Scope{Shared: true}, Filter: rowEventsUnderP, Sort: query.MustParseSort(crdt.IdField),
		Limit: limit, Offset: offset, MailboxCap: 4096,
	}, func(yield func(string, *anyenc.Value)) error {
		it, err := e.coll.Find(rowEventsUnderP).Sort(crdt.IdField).Limit(limit + 1).Offset(offset).Iter(e.ctx)
		if err != nil {
			return err
		}
		for it.Next() {
			d, derr := it.Doc()
			if derr != nil {
				return errors.Join(derr, it.Close())
			}
			id := d.Value().GetString(crdt.IdField)
			window = append(window, id)
			yield(id, anyencx.Clone(d.Value()))
		}
		return errors.Join(it.Err(), it.Close())
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Close() })
	require.Contains(t, window[:limit], "M")

	require.NoError(t, e.stage("M", rowEventsMove("M-move"))())
	require.Equal(t, []string{"C2", "P"}, cpRowStrings(e.storedRow("M"), anytype.TypeId, anytype.FieldCollections))
	assert.NoError(t, sub.Err())
}

// A record write of two records, with no row captured, reads each record's row
// from storage once: the event carries both.
func TestCollectionRowEvents_TwoRecordChangeOfAnotherDatasetReadsEachRow(t *testing.T) {
	e := newRowEventsEnv(t)
	a := &anyenc.Arena{}
	ch := rowEventsNote("M-own")
	ch.Records = append(ch.Records, crdt.RecordChange{Id: "n2", Upsert: true, Ops: []crdt.Op{
		{Type: crdt.OpSet, Path: []string{"text"}, Payload: a.NewString("second")},
	}})
	own := e.stage("M", ch)
	var (
		sub   *subscribe.Sub
		reads *atomic.Int64
	)
	e.between = func() {
		obj := e.st.PeekLoaded("M")
		notes, err := obj.Controller().OpenForRead(e.ctx, rowEventsNotes)
		require.NoError(t, err)
		sub, err = e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{ObjectId: "M", Dataset: rowEventsNotes}, MailboxCap: 4096},
			func(yield func(string, *anyenc.Value)) error {
				for _, id := range []string{"n1", "n2"} {
					doc, err := notes.FindId(e.ctx, id)
					if err != nil {
						return err
					}
					yield(id, anyencx.Clone(doc.Value()))
				}
				return nil
			})
		require.NoError(t, err)
		t.Cleanup(func() { _ = sub.Close() })
		reads = e.countEventReads()
	}
	require.NoError(t, own())
	require.NotNil(t, sub)

	events := sub.Events().GetAll()
	require.Len(t, events, 1)
	texts := map[string]string{}
	for _, r := range events[0].Updated {
		texts[r.Id] = r.Doc.GetString("text")
	}
	assert.Equal(t, map[string]string{"n1": "hi", "n2": "second"}, texts)
	assert.EqualValues(t, 2, reads.Load())
	require.NoError(t, sub.Err())
}

// M's row goes away after a reparent overtook M's event: the late event
// does not bring the row back.
func TestCollectionRowEvents_LateEventDoesNotResurrectRow(t *testing.T) {
	gone := []struct {
		how    string
		remove func(e *rowEventsEnv) error
	}{
		{"purged", func(e *rowEventsEnv) error { return e.coll.DeleteId(e.ctx, "M") }},
		{"tombstoned", func(e *rowEventsEnv) error {
			_, err := e.coll.UpdateId(e.ctx, "M", query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				v.Set(crdt.DeletedAtField, a.NewNumberInt(1_700_000_060))
				return v, true, nil
			}))
			return err
		}},
	}
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
	}{
		{"objects write", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		}},
		{"record write, stamp flushed after the replay", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsNote("M-own"))
		}},
		{"record write outside a replay", func(e *rowEventsEnv) func() error {
			return e.applyDirect(rowEventsNote("M-own"))
		}},
	} {
		for _, g := range gone {
			t.Run(tc.name+", "+g.how, func(t *testing.T) {
				e := newRowEventsEnv(t)
				all := e.subscribe(subscribe.Scope{Shared: true}, nil)
				underP := e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP)
				own := tc.own(e)
				reparent := e.stage("C", cpSetParentChange("C", "C-move", "P"))
				e.between = func() {
					assert.NoError(t, reparent())
					assert.NoError(t, g.remove(e))
					e.st.fireDeletionEvents(e.ctx, "M", purgeResult{removed: true})
				}
				require.NoError(t, own())
				require.Nil(t, e.between)

				held := heldAfter(map[string]bool{"P": true, "C": true, "M": true}, all.Events().GetAll())
				assert.Equal(t, map[string]bool{"P": true, "C": true}, held)
				assert.Empty(t, heldAfter(map[string]bool{}, underP.Events().GetAll()))
				require.NoError(t, all.Err())
				require.NoError(t, underP.Err())
			})
		}
	}
}

// The stored row cannot be read when an event behind a member pass looks for
// it: the event reports M's row as unreadable. A window that can read its rows
// again does so through the object the event came from and stays open. One
// that cannot ends as drifted and never receives the captured row.
func TestCollectionRowEvents_UnreadableStoredRow(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  func(e *rowEventsEnv) func() error
	}{
		{"objects write", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		}},
		{"record write, stamp flushed after the replay", func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsNote("M-own"))
		}},
		{"record write outside a replay", func(e *rowEventsEnv) func() error {
			return e.applyDirect(rowEventsNote("M-own"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			scope := subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}
			plain := e.subscribe(scope, nil)
			var sources []any
			rows := func(yield func(string, *anyenc.Value)) error {
				yield("M", e.storedRow("M"))
				return nil
			}
			refilling, err := e.st.engine.Subscribe(subscribe.SubConfig{
				Scope: scope, MailboxCap: 4096,
				Refill: func(source any) (subscribe.RefillRead, error) {
					sources = append(sources, source)
					return subscribe.RefillRead{Rows: rows, Lookup: func(string) (*anyenc.Value, error) { return e.storedRow("M"), nil }, Close: func() {}}, nil
				},
			}, rows)
			require.NoError(t, err)
			t.Cleanup(func() { _ = refilling.Close() })

			own := tc.own(e)
			reparent := e.stage("C", cpSetParentChange("C", "C-move", "P"))
			fail := func(id string) error {
				if id == "M" && cpCalledFrom("lookupLiveStored") {
					return errors.New("read failed")
				}
				return nil
			}
			e.between = func() {
				assert.NoError(t, reparent())
				e.db.failFind.Store(&fail)
			}
			err = own()
			e.db.failFind.Store(nil)
			require.NoError(t, err)
			require.Nil(t, e.between)

			assert.ErrorIs(t, plain.Err(), space.ErrSubscriptionDrifted)
			for _, ev := range plain.Events().GetAll() {
				assert.Empty(t, ev.VersionId, "only the pass's event reached the window")
				for _, u := range ev.Updated {
					assert.Equal(t, []string{"C", "P"}, cpRowStrings(u.Doc, anytype.TypeId, anytype.FieldCollections))
				}
			}
			require.Len(t, sources, 1)
			assert.Same(t, e.st.PeekLoaded("M"), sources[0])
			require.NoError(t, refilling.Err())
		})
	}
}

// resolvePostDoc keeps the captured row unless a member pass took a later
// apply sequence and the stored row is newer than the event's own chunk.
func TestCollectionRowEvents_ResolvePostDoc(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "resolve.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	shared, err := db.Collection(ctx, "spaceA_objects")
	require.NoError(t, err)
	failing := &cpFindErrColl{Collection: shared, failId: "unreadable", err: errors.New("read failed")}
	ctrl, err := crdt.NewControllerWithShared(ctx, "M", db, crdt.SharedCollections{properties.Dataset: failing},
		crdt.HandlerReg{Name: properties.Dataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
	require.NoError(t, err)

	row := func(id, name string, seq int, deleted bool) *anyenc.Value {
		a := &anyenc.Arena{}
		v := a.NewObject()
		v.Set(crdt.IdField, a.NewString(id))
		v.Set("name", a.NewString(name))
		if seq > 0 {
			v.Set(crdt.ApplySeqField, a.NewNumberInt(seq))
		}
		if deleted {
			v.Set(crdt.DeletedAtField, a.NewNumberInt(1))
		}
		return v
	}
	for _, v := range []*anyenc.Value{
		row("at8", "stored", 8, false),
		row("unstamped", "stored", 0, false),
		row("deleted", "stored", 4, true),
	} {
		require.NoError(t, shared.Insert(ctx, v))
	}

	for _, tc := range []struct {
		name     string
		dataset  string
		rowId    string
		docSeq   int
		batchSeq uint64
		passMax  uint64
		want     string
		wantErr  bool
	}{
		{name: "another dataset", dataset: "notes", rowId: "at8", docSeq: 5, passMax: 9, want: "captured"},
		{name: "no pass since the capture", rowId: "unreadable", docSeq: 5, passMax: 5, want: "captured"},
		{name: "no pass since the chunk", rowId: "unreadable", docSeq: 5, batchSeq: 9, passMax: 9, want: "captured"},
		{name: "pass wrote this row", rowId: "at8", docSeq: 5, passMax: 8, want: "stored"},
		{name: "pass wrote another row", rowId: "at8", docSeq: 8, passMax: 9, want: "captured"},
		{name: "stored row is the chunk's own", rowId: "at8", docSeq: 5, batchSeq: 8, passMax: 9, want: "captured"},
		{name: "row gone", rowId: "absent", docSeq: 5, passMax: 9},
		{name: "row tombstoned below the capture", rowId: "deleted", docSeq: 5, passMax: 9},
		{name: "read fails", rowId: "unreadable", docSeq: 5, passMax: 9, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Store{}
			s.memberPassMaxSeq.Store(tc.passMax)
			dataset := tc.dataset
			if dataset == "" {
				dataset = properties.Dataset
			}
			got, err := s.resolvePostDoc(ctx, postDocRead{
				ctrl: ctrl, captured: row(tc.rowId, "captured", tc.docSeq, false), dataset: dataset, rowId: tc.rowId, batchSeq: tc.batchSeq,
			})
			if tc.wantErr {
				require.Error(t, err)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			if tc.want == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tc.want, got.GetString("name"))
		})
	}
}

// A member pass raises the watermark to the sequence it writes before its
// transaction commits: no event can see the rewritten row under an older watermark.
func TestCollectionRowEvents_PassRaisesWatermarkBeforeCommit(t *testing.T) {
	e := newRowEventsEnv(t)
	var atCommit []uint64
	hook := func() {
		if cpCalledFrom("refinalizeCollectionMembersLocked") {
			atCommit = append(atCommit, e.st.memberPassMaxSeq.Load())
		}
	}
	e.db.onCommit.Store(&hook)
	defer e.db.onCommit.Store(nil)
	e.deliver("C", cpSetParentChange("C", "C-move", "P"))

	rowSeq := uint64(e.storedRow("M").GetInt(crdt.ApplySeqField))
	require.Equal(t, []string{"C", "P"}, cpRowStrings(e.storedRow("M"), anytype.TypeId, anytype.FieldCollections))
	assert.Equal(t, []uint64{rowSeq}, atCommit)
}

// A member pass whose transaction rolls back leaves the watermark where it was.
func TestCollectionRowEvents_RolledBackPassLeavesTheWatermark(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("M2", cpMemberCreateChange("M2", "C"))
	before := e.st.memberPassMaxSeq.Load()
	// The pass writes M, then fails on M2.
	fail := func(id string) error {
		if id == "M2" && cpCalledFrom("refinalizeCollectionMembersLocked") {
			return errors.New("update failed")
		}
		return nil
	}
	e.db.failUpdate.Store(&fail)
	defer e.db.failUpdate.Store(nil)
	e.deliver("C", cpSetParentChange("C", "C-move", "P"))

	require.Equal(t, []string{"C"}, cpRowStrings(e.storedRow("M"), anytype.TypeId, anytype.FieldCollections), "the pass rolled back")
	assert.Equal(t, before, e.st.memberPassMaxSeq.Load())
}

// A pass that rewrites several members leaves the mark at the highest
// sequence it took.
func TestCollectionRowEvents_PassMarkIsItsHighestSequence(t *testing.T) {
	e := newRowEventsEnv(t)
	e.deliver("M2", cpMemberCreateChange("M2", "C"))
	e.deliver("C", cpSetParentChange("C", "C-in", "P"))

	var seqs []uint64
	for _, id := range []string{"M", "M2"} {
		row := e.storedRow(id)
		require.Equal(t, []string{"C", "P"}, cpRowStrings(row, anytype.TypeId, anytype.FieldCollections))
		seqs = append(seqs, uint64(row.GetInt(crdt.ApplySeqField)))
	}
	require.NotEqual(t, seqs[0], seqs[1])
	assert.Equal(t, slices.Max(seqs), e.st.memberPassMaxSeq.Load())
}

func TestCollectionRowEvents_CarriedSeq(t *testing.T) {
	a := &anyenc.Arena{}
	row := a.NewObject()
	row.Set(crdt.ApplySeqField, a.NewNumberInt(9))
	for _, tc := range []struct {
		name          string
		seq, batchSeq uint64
		row           *anyenc.Value
		want          uint64
	}{
		{"no row", 5, 0, nil, 5},
		{"row written after the event", 5, 0, row, 9},
		{"row written after the event's chunk", 5, 8, row, 9},
		{"row of the event's chunk", 5, 9, row, 5},
		{"row of the event", 9, 0, row, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, carriedSeq(tc.seq, tc.batchSeq, tc.row))
		})
	}
}
