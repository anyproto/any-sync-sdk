package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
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

// rowEventsDB reports the FindId calls on the collections a store opens and its commits.
type rowEventsDB struct {
	anystore.DB
	onFind      atomic.Pointer[func()]
	onCommit    atomic.Pointer[func()]
	onCommitted atomic.Pointer[func()]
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
	return &rowEventsTx{WriteTx: tx, d: d}, nil
}

type rowEventsTx struct {
	anystore.WriteTx
	d *rowEventsDB
}

// Commit runs onCommit while the transaction is still open and onCommitted once it is not.
func (t *rowEventsTx) Commit() error {
	if h := t.d.onCommit.Load(); h != nil {
		(*h)()
	}
	err := t.WriteTx.Commit()
	if h := t.d.onCommitted.Load(); h != nil {
		(*h)()
	}
	return err
}

type rowEventsColl struct {
	anystore.Collection
	d *rowEventsDB
}

func (c *rowEventsColl) FindId(ctx context.Context, id any) (anystore.Doc, error) {
	if h := c.d.onFind.Load(); h != nil {
		(*h)()
	}
	return c.Collection.FindId(ctx, id)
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

// rowEventsApplied is one notified change of M and its apply sequence.
type rowEventsApplied struct {
	changeId string
	seq      uint64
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

// rowEventsSnapshot is what a subscriber starts from: the ids it holds and the
// committed apply sequence they were read at.
type rowEventsSnapshot struct {
	seq  uint64
	held map[string]bool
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

// heldNow lists the ids storage holds under filter.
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

// countResolveReads counts the stored-row reads the event path makes for a captured row.
func (e *rowEventsEnv) countResolveReads() *atomic.Int64 {
	var n atomic.Int64
	hook := func() {
		if cpCalledFrom("resolvePostDoc") {
			n.Add(1)
		}
	}
	e.db.onFind.Store(&hook)
	e.t.Cleanup(func() { e.db.onFind.Store(nil) })
	return &n
}

// rowEventsPass is a member pass that stops ahead of its commit and again ahead of its dispatch.
type rowEventsPass struct {
	atCommit, commit, committed, dispatch, done chan struct{}
}

// startPass runs pass on its own goroutine and returns once it stops ahead of its commit.
func (e *rowEventsEnv) startPass(pass func() error) *rowEventsPass {
	p := &rowEventsPass{
		atCommit: make(chan struct{}), commit: make(chan struct{}), committed: make(chan struct{}),
		dispatch: make(chan struct{}), done: make(chan struct{}),
	}
	stopAt := func(hook *atomic.Pointer[func()], reached, resume chan struct{}) {
		stop := func() {
			if cpCalledFrom("refinalizeCollectionMembersLocked") {
				hook.Store(nil)
				reached <- struct{}{}
				<-resume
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
	<-p.atCommit
	return p
}

// commitNow lets the pass commit and returns once it stops ahead of its dispatch.
func (p *rowEventsPass) commitNow() {
	p.commit <- struct{}{}
	<-p.committed
}

// finish lets the pass dispatch and waits for it.
func (p *rowEventsPass) finish() {
	p.dispatch <- struct{}{}
	<-p.done
}

// seqOf is the apply sequence of M's notified change changeId.
func (e *rowEventsEnv) seqOf(changeId string) uint64 {
	e.t.Helper()
	i := slices.IndexFunc(e.applied, func(a rowEventsApplied) bool { return a.changeId == changeId })
	require.GreaterOrEqual(e.t, i, 0, "change %s was notified", changeId)
	return e.applied[i].seq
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

func rowEventsDescribe(changeId, text string) crdt.Change {
	a := &anyenc.Arena{}
	return crdt.Change{
		ChangeId: changeId, Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
		Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString(text)},
		}}},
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

// heldAfter folds a window's events over the ids it held.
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

// updatedDescriptions lists any.description of every updated row, in event order.
func updatedDescriptions(events []space.SubscriptionEvent) (out []string) {
	for _, ev := range events {
		for _, u := range ev.Updated {
			out = append(out, u.Doc.GetString(anytype.TypeId, "description"))
		}
	}
	return out
}

// removalsOf counts the events that took id out of a window.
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

// rowEventsRemoval is one removal of a row from a window and the event that reported it.
type rowEventsRemoval struct {
	changeId string
	seq      uint64
	reason   space.RemoveReason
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

func rowEventsDescriptionIs(v string) query.Filter {
	return query.Key{Path: []string{anytype.TypeId, "description"}, Filter: query.NewComp(query.CompOpEq, v)}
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
			ch := e.direct(rowEventsNote("M-own"))
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(e.t, err)
			return func() error { return obj.ApplyDecoded(e.ctx, ch) }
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
				if len(op.Path) != 2 || op.Path[0] != collectionsPath[0] || op.Path[1] != collectionsPath[1] {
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

// M is under P. M's change commits, a window on P's members opens, and the pass
// that takes M out of P commits but dispatches only after M's event. M's event
// carries the stored row and reports that row's apply sequence. It keeps a
// version, and the change's id unless it is a replay's stamp event, which has
// none. A consumer that applies only the events above its snapshot's sequence
// ends on what storage holds. The same holds for a row that was not captured:
// no subscriber covered it when its change applied.
func TestCollectionRowEvents_EventBehindACommittedPassReportsTheRowSequence(t *testing.T) {
	objectsWrite := func(e *rowEventsEnv) func() error {
		return e.stage("M", rowEventsDescribe("M-own", "d"))
	}
	replayedNote := func(e *rowEventsEnv) func() error {
		return e.stage("M", rowEventsNote("M-own"))
	}
	directNote := func(e *rowEventsEnv) func() error {
		ch := e.direct(rowEventsNote("M-own"))
		obj, err := e.st.Get(e.ctx, "M")
		require.NoError(e.t, err)
		return func() error { return obj.ApplyDecoded(e.ctx, ch) }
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
	obj, err := e.st.Get(e.ctx, "M")
	require.NoError(t, err)
	items := []object.ClaimedChange{{Change: e.direct(rowEventsNote("M-first"))}, {Change: e.direct(rowEventsNote("M-second"))}}
	var sub *subscribe.Sub
	e.between = func() { sub = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
	_, err = obj.ApplyClaimedBatch(e.ctx, items)
	require.NoError(t, err)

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
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(t, err)
			items := make([]object.ClaimedChange, len(tc.batch))
			for i, ch := range tc.batch {
				items[i].Change = e.direct(ch)
			}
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
			_, err = obj.ApplyClaimedBatch(e.ctx, items)
			require.NoError(t, err)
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
// chunk's stamp has no captured row, and no member pass runs. Flushed ahead of
// a single objects write, the stamp carries that write's row and reports its
// apply sequence. Flushed ahead of a chunk of two, it carries the chunk's last
// row and keeps its own sequence, below both of the chunk's events.
func TestCollectionRowEvents_UncapturedStampAheadOfAnotherUnit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		descriptions []string
		// stampSeq names the change whose apply sequence the stamp's event reports.
		stampSeq string
	}{
		{"a single objects write", []string{"a"}, "M-describe-0"},
		{"a chunk of two objects writes", []string{"a", "b"}, fmt.Sprintf("M-note-%d", object.ReplayBatchChunk-1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			own := e.stageBatch(object.ReplayBatchChunk, tc.descriptions...)
			var sub *subscribe.Sub
			e.between = func() { sub = e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil) }
			require.NoError(t, own())

			events := sub.Events().GetAll()
			require.Len(t, events, 1+len(tc.descriptions))
			require.Equal(t, 1, stampEvents(events[:1]), "the stamp goes out first")
			last := tc.descriptions[len(tc.descriptions)-1]
			assert.Equal(t, last, updatedDescriptions(events[:1])[0], "the stamp carries the stored row")
			want := []uint64{e.seqOf(tc.stampSeq)}
			for i := range tc.descriptions {
				want = append(want, e.seqOf(fmt.Sprintf("M-describe-%d", i)))
			}
			got := make([]uint64, len(events))
			for i, ev := range events {
				got[i] = ev.ApplySeq
			}
			assert.Equal(t, want, got)
			assert.True(t, slices.IsSorted(got))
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

// A pending stamp is not sent when it is flushed ahead of a change of another
// apply unit and a member pass took a sequence since the stamp. It is sent ahead
// of a change of the chunk that last queued it, after the replay, and with no
// pass since.
func TestCollectionRowEvents_PendingStampAheadOfAnotherUnit(t *testing.T) {
	const earlier, chunk = 5, 9
	for _, tc := range []struct {
		name                     string
		queuedBy, flushedIn      uint64
		aheadOfChange, passSince bool
		sent                     bool
	}{
		{"single change after a single change", 0, 0, true, true, false},
		{"single change after a chunk", earlier, 0, true, true, false},
		{"chunk after a single change", 0, chunk, true, true, false},
		{"chunk after an earlier chunk", earlier, chunk, true, true, false},
		{"change of the stamp's chunk", chunk, chunk, true, true, true},
		{"after the replay", earlier, 0, false, true, true},
		{"another unit, no pass since", earlier, chunk, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("M", rowEventsDescribe("M-before", "b"))
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(t, err)
			row := e.storedRow("M")
			seq := uint64(row.GetInt(crdt.ApplySeqField))
			require.LessOrEqual(t, e.st.memberPassMaxSeq.Load(), seq)
			if tc.passSince {
				e.st.raiseMemberPassMaxSeq(seq + 1)
			}
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)

			e.st.emitCoalescedStampEntries(e.ctx, coalescedStampBatch{
				ctrl: obj.Controller(), source: obj, objectId: "M", batchSeq: tc.flushedIn, aheadOfChange: tc.aheadOfChange,
				entries: []pendingStampEntry{{
					versionId: "v", applySeq: seq, batchSeq: tc.queuedBy,
					stamp: crdt.ObjectStamp{
						Dataset: properties.Dataset, RowId: "M", PostDoc: row,
						Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"modifiedAt"}}},
					},
				}},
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
	reads := e.countResolveReads()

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
	reads := e.countResolveReads()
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
	own := e.stage("M", crdt.Change{
		ChangeId: "M-delete", Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_060,
		Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	})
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

			own := e.stageBatch(object.ReplayBatchChunk, tc.descriptions...)
			e.reparentBetween("X")
			require.NoError(t, own())
			require.Nil(t, e.between)

			events := sub.Events().GetAll()
			require.Zero(t, stampEvents(events))
			require.Len(t, events, len(tc.descriptions))
			for _, ev := range events {
				require.Len(t, ev.Updated, 1)
				mirror.apply(ev.Updated[0].Ops)
				assert.Equal(t, rowEventsFields(ev.Updated[0].Doc), rowEventsFields(mirror.doc), "change %s", ev.ChangeId)
			}
			assert.Equal(t, rowEventsFields(e.storedRow("M")), rowEventsFields(mirror.doc))
			assert.NotEqual(t, before, mirror.doc.Get("modifiedAt").String())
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
	for name, own := range map[string]func(e *rowEventsEnv) func() error{
		"replay batch": func(e *rowEventsEnv) func() error { return e.stageBatch(1, "later") },
		"claimed batch": func(e *rowEventsEnv) func() error {
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(e.t, err)
			items := []object.ClaimedChange{
				{Change: e.direct(rowEventsNote("M-note"))},
				{Change: e.direct(rowEventsDescribe("M-describe", "later"))},
			}
			return func() error {
				_, err := obj.ApplyClaimedBatch(e.ctx, items)
				return err
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRowEventsEnv(t)
			e.deliver("X", cpCollectionCreateChange("X", ""))
			e.deliver("N", cpMemberCreateChange("N", "X"))
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
			run := own(e)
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
	for name, own := range map[string]func(e *rowEventsEnv) func() error{
		"objects write": func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsDescribe("M-own", "d"))
		},
		"stamp flushed after the replay": func(e *rowEventsEnv) func() error {
			return e.stage("M", rowEventsNote("M-own"))
		},
		"stamp flushed ahead of an objects write": func(e *rowEventsEnv) func() error {
			return e.stageBatch(1, "d")
		},
		"stamp outside a replay": func(e *rowEventsEnv) func() error {
			ch := e.direct(rowEventsNote("M-own"))
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(e.t, err)
			return func() error { return obj.ApplyDecoded(e.ctx, ch) }
		},
	} {
		t.Run(name, func(t *testing.T) {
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
			run := own(e)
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

// goroutineBlockedIn reports whether a goroutine waits for a mutex inside fn.
func goroutineBlockedIn(fn string) bool {
	buf := make([]byte, 1<<20)
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, fn) && strings.Contains(g, "sync.(*Mutex).Lock") {
			return true
		}
	}
	return false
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
			// hold takes the engine's lock in a snapshot callback and keeps it until the
			// caller's next event waits for it and the pass commits.
			hold := func() {
				go func() {
					defer close(released)
					holder, err := e.st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{Shared: true}}, func(func(string, *anyenc.Value)) error {
						close(held)
						assert.Eventually(t, func() bool { return goroutineBlockedIn("(*Engine).OnApplyLazy") }, 5*time.Second, time.Millisecond)
						e.st.collectionParentsMu.Lock()
						e.st.collectionParents["C"] = "P"
						e.st.collectionParentsMu.Unlock()
						go func() {
							defer close(passDone)
							e.st.refinalizeCollectionMembers(e.ctx, "C")
						}()
						assert.Eventually(t, func() bool { return e.underP() == 1 }, 5*time.Second, time.Millisecond)
						return nil
					})
					if assert.NoError(t, err) {
						t.Cleanup(func() { _ = holder.Close() })
					}
				}()
				<-held
			}
			own := tc.arm(e, hold)
			sub := e.subscribe(subscribe.Scope{ObjectId: "M", Dataset: properties.Dataset}, nil)
			require.NoError(t, own())
			<-released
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
	reads := e.countResolveReads()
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

// M's row goes away after a reparent overtook M's event: the late event
// does not bring the row back.
func TestCollectionRowEvents_LateEventDoesNotResurrectRow(t *testing.T) {
	gone := map[string]func(e *rowEventsEnv) error{
		"purged": func(e *rowEventsEnv) error { return e.coll.DeleteId(e.ctx, "M") },
		"tombstoned": func(e *rowEventsEnv) error {
			_, err := e.coll.UpdateId(e.ctx, "M", query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				v.Set(crdt.DeletedAtField, a.NewNumberInt(1_700_000_060))
				return v, true, nil
			}))
			return err
		},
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
			ch := e.direct(rowEventsNote("M-own"))
			obj, err := e.st.Get(e.ctx, "M")
			require.NoError(e.t, err)
			return func() error { return obj.ApplyDecoded(e.ctx, ch) }
		}},
	} {
		for how, remove := range gone {
			t.Run(tc.name+", "+how, func(t *testing.T) {
				e := newRowEventsEnv(t)
				all := e.subscribe(subscribe.Scope{Shared: true}, nil)
				underP := e.subscribe(subscribe.Scope{Shared: true}, rowEventsUnderP)
				own := tc.own(e)
				reparent := e.stage("C", cpSetParentChange("C", "C-move", "P"))
				e.between = func() {
					assert.NoError(t, reparent())
					assert.NoError(t, remove(e))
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
		noSeqs   bool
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
		{name: "captured row without a sequence", rowId: "unstamped", passMax: 0, want: "stored"},
		{name: "store without sequences", rowId: "unstamped", noSeqs: true, docSeq: 5, want: "stored"},
		{name: "store without sequences, row tombstoned", rowId: "deleted", noSeqs: true, docSeq: 5},
		{name: "store without sequences, read fails", rowId: "unreadable", noSeqs: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Store{}
			if !tc.noSeqs {
				s.applySeqs = crdt.NewApplySeqAllocator(nil)
			}
			s.raiseMemberPassMaxSeq(tc.passMax)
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
	e.deliver("C", cpSetParentChange("C", "C-move", "P"))
	e.db.onCommit.Store(nil)

	rowSeq := uint64(e.storedRow("M").GetInt(crdt.ApplySeqField))
	require.Equal(t, []string{"C", "P"}, cpRowStrings(e.storedRow("M"), anytype.TypeId, anytype.FieldCollections))
	assert.Equal(t, []uint64{rowSeq}, atCommit)
}

// The member-pass watermark only rises.
func TestCollectionRowEvents_MemberPassMaxSeqIsMonotonic(t *testing.T) {
	s := &Store{}
	for _, seq := range []uint64{3, 7, 5, 7, 0} {
		s.raiseMemberPassMaxSeq(seq)
	}
	assert.EqualValues(t, 7, s.memberPassMaxSeq.Load())
}
