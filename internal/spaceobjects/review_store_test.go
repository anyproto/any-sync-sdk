package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"testing"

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
)

// ---- parked create, then a write that depends on it ----

// gbParkSteps: a type with one property, an object of it created with the
// type's pair, and three later writes of the shapes shipped writers send.
func gbParkSteps() (defs []ucStep, create ucStep, edits map[string]ucStep) {
	a := &anyenc.Arena{}
	obj := ucObjs[0]
	ts := int64(1_700_000_000)
	mk := func(tree, id string, ch crdt.Change) ucStep {
		ts++
		ch.ChangeId, ch.Timestamp = tree+"/"+id, ts
		return ucStep{tree: tree, label: id, ch: ch}
	}
	typ := mk(ucTypeId, "type", ucTypeRow(ucTypeId))
	def := mk(ucTypeId, "def", ucPropDef(ucPropS, "ps", ""))
	create = mk(obj, "create", ucRow(obj, ucPair(ucTypeId, def.ch.ChangeId), true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
		anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId), ucTypeId+"."+ucPropS, a.NewString("t"))}))
	edits = map[string]ucStep{
		// Space.Modify on `objects`, upsert false: empty DataVersion.
		"strict": mk(obj, "edit", ucRow(obj, "", false, crdt.Op{Type: crdt.OpSet, Path: []string{"any", "description"}, Payload: a.NewString("edited")})),
		// Properties().Set / the bin route: upsert true.
		"upsert": mk(obj, "edit", ucRow(obj, "", true, crdt.Op{Type: crdt.OpSet, Path: []string{"any", "description"}, Payload: a.NewString("edited")})),
	}
	return []ucStep{typ, def}, create, edits
}

func TestReview01_WriteBehindAParkedCreate(t *testing.T) {
	defs, create, edits := gbParkSteps()
	orders := []struct {
		name  string
		steps func(d *ucDev, edit ucStep)
	}{
		{"definitions first", func(d *ucDev, e ucStep) { d.deliver(defs[0]); d.deliver(defs[1]); d.deliver(create); d.deliver(e) }},
		{"object first", func(d *ucDev, e ucStep) { d.deliver(create); d.deliver(e); d.deliver(defs[0]); d.deliver(defs[1]) }},
		{"object first, one batch", func(d *ucDev, e ucStep) {
			d.put(create)
			d.put(e)
			d.get(create.tree)
			d.deliver(defs[0])
			d.deliver(defs[1])
		}},
		{"definition landed, not drained yet", func(d *ucDev, e ucStep) { d.deliver(create); d.deliver(defs[0]); d.deliver(defs[1]); d.deliver(e) }},
	}
	for _, kind := range []string{"strict", "upsert"} {
		for _, o := range orders {
			t.Run(kind+"/"+o.name, func(t *testing.T) {
				d := newUCDev(t, "d", nil)
				o.steps(d, edits[kind])
				d.drain()
				row := d.rawRow(create.tree)
				require.NotNil(t, row)
				live := row.GetString("any", "description")
				t.Logf("after the drain: description=%q parked=%d rejected=[%s]", live, len(countDetached(t, d.ctx, d.st)), d.rejKeys(create.tree))
				d.reindex(create.tree)
				t.Logf("after a rebuild: description=%q", d.rawRow(create.tree).GetString("any", "description"))
				assert.Equal(t, "edited", live)
			})
		}
	}
}

// ---- strict write of a record the writer lacks ----

func gbNotesTypes() []handler.Type {
	return []handler.Type{{Id: "gb-type", Name: "GB", Datasets: []handler.Dataset{{
		Name: "gb_notes", HandlerVersion: 1,
		Schema: schema.Dataset{IdRule: schema.IdUser, DeleteBy: schema.DeleteByAuthor, Fields: []schema.Field{
			{Id: "text", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
			{Id: "done", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
			{Id: "by", Stamp: schema.StampCreator},
		}},
	}}}}
}

type gbPair struct {
	envA, envB *loadEnv
	a, b       *object.Object
}

// gbTwoDevices is one object held by two devices of one account, on real trees.
func gbTwoDevices(t *testing.T, seed ...crdt.Change) gbPair {
	envA, envB := newLoadEnv(t, "a"), newLoadEnv(t, "b")
	sa, sb := envA.openTypes(t, "a", gbNotesTypes()), envB.openTypes(t, "b", gbNotesTypes())
	objA, err := sa.st.Create(envA.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	for _, ch := range seed {
		if ch.Dataset == properties.Dataset {
			ch.Records[0].Id = objA.Id()
		}
		res, err := objA.LocalWrite(envA.ctx, ch)
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
	}
	objB, err := sb.st.PutTreeFromPayload(envB.ctx, envA.treePayload(t, objA.Id()))
	require.NoError(t, err)
	envB.deliver(t, objB, envA.treePayload(t, objA.Id()))
	require.ElementsMatch(t, objA.Tree().Heads(), objB.Tree().Heads())
	return gbPair{envA, envB, objA, objB}
}

func (p gbPair) exchange(t *testing.T) {
	pa, pb := p.envA.treePayload(t, p.a.Id()), p.envB.treePayload(t, p.b.Id())
	p.envB.deliver(t, p.b, pa)
	p.envA.deliver(t, p.a, pb)
	require.ElementsMatch(t, p.a.Tree().Heads(), p.b.Tree().Heads(), "same DAG")
}

func gbNote(id string, upsert bool, ts int64, op crdt.Op) crdt.Change {
	return crdt.Change{Dataset: "gb_notes", Timestamp: ts, Records: []crdt.RecordChange{{Id: id, Upsert: upsert, Ops: []crdt.Op{op}}}}
}

func gbSet(field, v string) crdt.Op {
	a := &anyenc.Arena{}
	return crdt.Op{Type: crdt.OpSet, Path: []string{field}, Payload: a.NewString(v)}
}

func gbRow(v *anyenc.Value) string {
	if v == nil {
		return "absent"
	}
	return fmt.Sprintf("text=%q done=%q deleted=%v", v.GetString("text"), v.GetString("done"), v.Get(crdt.DeletedAtField) != nil)
}

func TestReview03_RejectedWriteIsStoredAndAppliedElsewhere(t *testing.T) {
	for name, op := range map[string]crdt.Op{"strict modify": gbSet("done", "yes"), "author-gated delete": {Type: crdt.OpDelete}} {
		t.Run(name, func(t *testing.T) {
			p := gbTwoDevices(t)
			// B creates the record; A, which has not received it, writes it by id.
			_, err := p.b.LocalWrite(p.envB.ctx, gbNote("intro", true, 1_700_000_100, gbSet("text", "hello")))
			require.NoError(t, err)
			heads := p.a.Tree().Heads()
			res, err := p.a.LocalWrite(p.envA.ctx, gbNote("intro", false, 1_700_000_101, op))
			require.NoError(t, err)
			t.Logf("A: changeId=%q rejections=%v heads moved=%v", res.ChangeId, res.Rejections, fmt.Sprint(heads) != fmt.Sprint(p.a.Tree().Heads()))
			p.exchange(t)
			ra := gbRow(p.a.Controller().Get(p.envA.ctx, "gb_notes", "intro"))
			rb := gbRow(p.b.Controller().Get(p.envB.ctx, "gb_notes", "intro"))
			t.Logf("A row: %s", ra)
			t.Logf("B row: %s", rb)
			assert.Equal(t, ra, rb, "same DAG, different record")
		})
	}
}

// ---- modifiedAt when an edit races a delete ----

func TestReview07_ModifiedAtAfterEditRacesDelete(t *testing.T) {
	for _, race := range []string{"edit", "delete"} {
		t.Run("delete against "+race, func(t *testing.T) {
			diverged := 0
			const n = 10
			for i := range n {
				a := &anyenc.Arena{}
				row := crdt.Change{Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_000,
					Records: []crdt.RecordChange{{Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"any", "name"}, Payload: a.NewString("doc")}}}}}
				p := gbTwoDevices(t, row, gbNote("n1", true, 1_700_000_001, gbSet("text", "hello")))
				_, err := p.a.LocalWrite(p.envA.ctx, gbNote("n1", false, 1_700_000_100, crdt.Op{Type: crdt.OpDelete}))
				require.NoError(t, err)
				second := gbSet("text", "bye")
				if race == "delete" {
					second = crdt.Op{Type: crdt.OpDelete}
				}
				_, err = p.b.LocalWrite(p.envB.ctx, gbNote("n1", false, 1_700_000_200, second))
				require.NoError(t, err)
				p.exchange(t)
				at := func(env *loadEnv, o *object.Object) string {
					r := o.Controller().Get(env.ctx, properties.Dataset, o.Id())
					require.NotNil(t, r)
					return r.Get("modifiedAt").String()
				}
				ma, mb := at(p.envA, p.a), at(p.envB, p.b)
				if ma != mb {
					diverged++
					if diverged == 1 {
						t.Logf("object %d: device A modifiedAt=%s, device B modifiedAt=%s", i, ma, mb)
					}
				}
			}
			t.Logf("%d of %d objects end with a different modifiedAt", diverged, n)
			assert.Zero(t, diverged)
		})
	}
}

// ---- live window against an own event dispatched late ----

// gbServe serves scripted trees like scriptSpace, and runs hook between the
// commit of a synced change and its AfterApply, where the scheduler may stop it.
func gbServe(t *testing.T, sp *scriptSpace, st *Store, hook func(id string, ch *crdt.Change)) {
	_ = st.cache.Close(context.Background())
	st.cache = stubCache(func(ctx context.Context, id string) (*object.Object, error) {
		tree := sp.tree(id)
		ctrl, err := st.newController(ctx, id)
		if err != nil {
			return nil, err
		}
		after := st.afterApplyFor()
		obj, err := object.New(object.Config{
			SpaceId: st.spaceId, Controller: ctrl, Gate: st.gateFor(id, ctrl), WarmGate: st.warmGateFor(ctrl),
			CatalogChange: st.catalogChangeFor(id), AfterReplay: st.afterReplayFor(),
			AfterApply: func(ctx context.Context, o *object.Object, ch *crdt.Change, res *crdt.ApplyResult) {
				hook(id, ch)
				after(ctx, o, ch, res)
			},
		}, func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) { return tree, nil })
		if err != nil {
			return nil, err
		}
		return obj, obj.ColdRestore(ctx)
	})
	t.Cleanup(func() { _ = st.Close() })
}

func TestReview08_LiveWindowKeepsUpWithAReparent(t *testing.T) {
	for _, own := range []string{"objects write", "record write"} {
		t.Run(own, func(t *testing.T) {
			ctx := context.Background()
			db, err := anystore.Open(ctx, t.TempDir()+"/gb.db", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", ExtTypes: gbNotesTypes()})
			require.NoError(t, st.EnsureApplySeq(ctx))
			sp := newScriptSpace()
			var between func()
			gbServe(t, sp, st, func(id string, ch *crdt.Change) {
				if id == "M" && between != nil {
					f := between
					between = nil
					f()
				}
			})
			ord := ""
			next := func() string { ord = scriptOrderIds.Next(ord); return ord }
			cpDeliver(t, sp, st, "P", 1, next(), cpCollectionCreateChange("P", ""))
			cpDeliver(t, sp, st, "C", 1, next(), cpCollectionCreateChange("C", ""))
			cpDeliver(t, sp, st, "M", 1, next(), cpMemberCreateChange("M", "C"))

			coll, err := st.SharedObjects(ctx)
			require.NoError(t, err)
			flt := query.Key{Path: []string{anytype.TypeId, anytype.FieldCollections}, Filter: query.NewComp(query.CompOpEq, "P")}
			sub, err := st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{Shared: true}, Filter: flt, MailboxCap: 64},
				func(yield func(string, *anyenc.Value)) error {
					it, err := coll.Find(flt).Iter(ctx)
					if err != nil {
						return err
					}
					for it.Next() {
						d, derr := it.Doc()
						if derr != nil {
							return errors.Join(derr, it.Close())
						}
						yield(d.Value().GetString("id"), anyencx.Clone(d.Value()))
					}
					return errors.Join(it.Err(), it.Close())
				})
			require.NoError(t, err)
			defer sub.Close()

			// M's change commits; before its event goes out, C moves under P.
			reparent := cpStageAndApply(t, sp, st, "C", 2, next(), cpSetParentChange("C", "C-move", "P"))
			between = func() { assert.NoError(t, reparent()) }
			ch := gbNote("n1", true, 1_700_000_050, gbSet("text", "hi"))
			if own == "objects write" {
				a := &anyenc.Arena{}
				ch = crdt.Change{Dataset: properties.Dataset, FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
					Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"any", "description"}, Payload: a.NewString("d")}}}}}
			}
			ch.ChangeId = "M-own"
			cpDeliver(t, sp, st, "M", 2, next(), ch)

			held := map[string]bool{}
			for _, ev := range sub.Events().GetAll() {
				for _, r := range ev.Added {
					held[r.Id] = true
					t.Logf("applySeq=%d added %s", ev.ApplySeq, r.Id)
				}
				for _, r := range ev.Removed {
					delete(held, r.Id)
					t.Logf("applySeq=%d removed %s (%s)", ev.ApplySeq, r.Id, r.Reason)
				}
			}
			row, err := coll.FindId(ctx, "M")
			require.NoError(t, err)
			t.Logf("stored: collections=%v applySeq=%d", cpRowStrings(row.Value(), "any", "collections"), row.Value().GetInt("_applySeq"))
			fresh, err := coll.Find(flt).Count(ctx)
			require.NoError(t, err)
			require.NoError(t, sub.Err())
			assert.Equal(t, fresh, len(held), "a fresh query returns %d rows, the live window holds %d", fresh, len(held))
		})
	}
}

// ---- collection drop that fails during a rebuild ----

type gbDropDB struct {
	anystore.DB
	name  string
	fails int
}

func (d *gbDropDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := d.DB.OpenCollection(ctx, name)
	if err != nil || name != d.name {
		return c, err
	}
	return &gbDropColl{Collection: c, db: d}, nil
}

type gbDropColl struct {
	anystore.Collection
	db *gbDropDB
}

func (c *gbDropColl) Drop(ctx context.Context) error {
	if c.db.fails > 0 {
		c.db.fails--
		return errors.New("disk I/O error")
	}
	return c.Collection.Drop(ctx)
}

func TestReview09_RebuildAfterAFailedDrop(t *testing.T) {
	typesAt := func(v int) []handler.Type {
		return []handler.Type{{Id: "gb-cnt", Name: "C", Datasets: []handler.Dataset{{
			Name: "gb_counts", HandlerVersion: v, Handler: &crdt.DefaultHandler{},
			Schema: schema.Dataset{Fields: []schema.Field{{Id: "n", Schema: schema.Leaf(schema.KindNumber)}}}}}}}
	}
	env := newLoadEnv(t, "d")
	s := env.openTypes(t, "sdk", typesAt(1))
	obj, err := s.st.Create(env.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	id := obj.Id()
	a := &anyenc.Arena{}
	for range 3 {
		_, err = obj.LocalWrite(env.ctx, crdt.Change{Dataset: "gb_counts", Records: []crdt.RecordChange{{Id: "r", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpInc, Path: []string{"n"}, Payload: a.NewNumberInt(1)}}}}})
		require.NoError(t, err)
	}
	s.close()

	// The app is upgraded: the handler version moves, the next load rebuilds.
	s = env.openTypes(t, "sdk", typesAt(2))
	s.st.db = &gbDropDB{DB: s.st.db, name: id + "_gb_counts", fails: 1}
	obj, err = s.st.Get(env.ctx, id)
	t.Logf("first load: err=%v", err)
	if err != nil {
		obj, err = s.st.Get(env.ctx, id)
		require.NoError(t, err)
	}
	n := obj.Controller().Get(env.ctx, "gb_counts", "r").GetInt("n")
	t.Logf("n=%d, want 3; ReindexPending=%v gap=%v versions=%v", n, obj.Controller().ReindexPending(), s.st.gaps.Has(id), s.state(id).versions)
	assert.Equal(t, 3, n)
}
