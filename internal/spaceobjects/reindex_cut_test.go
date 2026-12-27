package spaceobjects

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

// reopenProbed restarts the device over a wipe probe that the registry
// reads through too. The sweep of the new store is off.
func (f *defRebuild) reopenProbed() *wipeProbeDB {
	d := f.d
	d.close()
	db, err := anystore.Open(d.ctx, d.path, nil)
	require.NoError(f.t, err)
	d.db = db
	p := &wipeProbeDB{DB: db}
	d.openStore(p)
	d.st.stopSweep()
	return p
}

// cutAtWrite fails every write transaction from the n-th one on.
func cutAtWrite(p *wipeProbeDB, n int64) {
	var writes atomic.Int64
	p.onWrite(func() {
		if writes.Add(1) == n {
			p.failWrites(errors.New("power cut"))
		}
	})
}

// mergeSteps puts the records of steps into one change, as a dataset
// declared with its fields is written.
func mergeSteps(steps ...ucStep) ucStep {
	out := steps[len(steps)-1]
	out.ch.Records = nil
	for _, s := range steps {
		out.ch.Records = append(out.ch.Records, s.ch.Records...)
	}
	return out
}

var notesOfType = types.CollectionName(ucTypeId, "notes")

func (f *defRebuild) counter(rec string) int {
	coll, ok, err := f.d.st.KeyedCollection(f.d.ctx, notesOfType)
	require.NoError(f.t, err)
	require.True(f.t, ok)
	doc, err := coll.FindId(f.d.ctx, ucTypeId+"/"+rec)
	if err != nil {
		return -1
	}
	return doc.Value().GetInt("n")
}

// deliverCounter creates the type with a per-space dataset `notes` of its
// own, holding one number field `n`.
func (f *defRebuild) deliverCounter() ucStep {
	head := datasetDefStep("head-notes", 21, "def", "dataset", "key", "notes", "part", "part-notes",
		"module", types.RecordsModule, "idRule", "user")
	head.ch.Records[0].Ops[0].Payload.Set(typetype.DefFieldPerSpace, (&anyenc.Arena{}).NewTrue())
	def := mergeSteps(datasetDefStep("part-notes", 20, "def", "part", "key", "notes"), head,
		datasetDefStep("field-n", 22, "def", "field", "key", "n", "dataset", "head-notes", "kind", "number", "mutableBy", "any"))
	f.d.deliver(f.typ)
	f.d.deliver(def)
	return def
}

// rebuildToWipe returns start, which runs rebuild until the type's
// collections are wiped, and finish, which lets it end.
func (f *defRebuild) rebuildToWipe(p *wipeProbeDB, rebuild func() error) (start, finish func()) {
	wiped, release, typeDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var paused, started, finished atomic.Bool
	// The type's replay starts once its collections are wiped.
	p.onWrite(func() {
		if cpCalledFrom("ColdRestore") && paused.CompareAndSwap(false, true) {
			close(wiped)
			<-release
		}
	})
	start = func() {
		if !started.CompareAndSwap(false, true) {
			return
		}
		go func() { typeDone <- rebuild() }()
		select {
		case <-wiped:
		case <-time.After(10 * time.Second):
			assert.Fail(f.t, "the type was not wiped")
		}
	}
	finish = func() {
		if !finished.CompareAndSwap(false, true) {
			return
		}
		close(release)
		if !started.Load() {
			return
		}
		select {
		case err := <-typeDone:
			assert.NoError(f.t, err)
		case <-time.After(10 * time.Second):
			assert.Fail(f.t, "the type's rebuild did not end")
		}
	}
	f.t.Cleanup(finish)
	return start, finish
}

// crossFreeze wipes the type under the first collection open that at accepts.
func (f *defRebuild) crossFreeze(p *wipeProbeDB, at func(name string) bool) (crossed *atomic.Bool, finish func()) {
	start, finish := f.rebuildToWipe(p, func() error { _, err := f.d.st.Get(f.d.ctx, ucTypeId); return err })
	crossed = &atomic.Bool{}
	p.onOpen(func(name string) {
		if at(name) && crossed.CompareAndSwap(false, true) {
			start()
		}
	})
	return crossed, finish
}

// A type holds a counter in a per-space dataset of its own. Its rebuild is
// cut ahead of each write transaction it opens and finished after a restart:
// every increment counts once.
func TestDefinitionRebuild_CutAtEachWriteCountsAnIncrementOnce(t *testing.T) {
	for n := int64(1); ; n++ {
		require.Less(t, n, int64(60))
		f := newDefRebuild(t)
		d := f.d
		a := &anyenc.Arena{}
		def := f.deliverCounter()
		for i := range 3 {
			d.deliver(defRebuildStep(ucTypeId, fmt.Sprintf("inc%d", i), 30+int64(i), crdt.Change{
				Dataset: notesOfType, DataVersion: ucPair(ucTypeId, def.ch.ChangeId),
				Records: []crdt.RecordChange{{Id: "c", Upsert: true,
					Ops: []crdt.Op{{Type: crdt.OpInc, Path: []string{"n"}, Payload: a.NewNumberInt(1)}}}},
			}))
		}
		d.drain()
		require.Equal(t, 3, f.counter("c"))

		p := f.reopenProbed()
		f.markStale(ucTypeId)
		cutAtWrite(p, n)
		_, err := d.st.Get(d.ctx, ucTypeId)
		d.restart()
		d.st.stopSweep()
		d.get(ucTypeId)
		d.drain()
		assert.Equal(t, 3, f.counter("c"), "cut at write %d", n)
		assert.Empty(t, countDetached(t, d.ctx, d.st), "cut at write %d", n)
		if err == nil || t.Failed() {
			return
		}
	}
}

// A type with a dataset of its own, whose schema grew between a record's
// create and a strict edit of it, and an object with a synced and a local
// value of the type. The type's rebuild is cut ahead of each write
// transaction it opens; after a restart the store recovers in any order.
func TestDefinitionRebuild_CutAtEachWriteRecoversInAnyOrder(t *testing.T) {
	const obj = "objO"
	orders := []struct {
		name    string
		recover func(d *ucDev)
	}{
		{"resume at open", func(d *ucDev) { d.st.ResumePendingDefinitions(d.ctx); d.get(obj); d.get(ucTypeId) }},
		{"type first", func(d *ucDev) { d.get(ucTypeId); d.get(obj) }},
		{"object first", func(d *ucDev) { d.get(obj); d.get(ucTypeId) }},
		{"drain first", func(d *ucDev) { d.drain(); d.get(obj); d.get(ucTypeId) }},
	}
	for _, order := range orders {
		for _, objectStale := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, object stale %v", order.name, objectStale), func(t *testing.T) {
				for n := int64(1); ; n++ {
					require.Less(t, n, int64(60))
					f := newDefRebuild(t)
					d := f.d
					a := &anyenc.Arena{}
					d.deliver(f.typ)
					d.deliver(f.def)
					d.deliver(defRebuildStep(ucTypeId, "defLocal", 4, ucPropDef(ucPropL, "pl", "local")))
					notes := mergeSteps(datasetDefStep("part-notes", 20, "def", "part", "key", "notes"),
						datasetDefStep("head-notes", 21, "def", "dataset", "key", "notes", "part", "part-notes",
							"module", types.RecordsModule, "idRule", "user"),
						datasetDefStep("field-title", 22, "def", "field", "key", "title", "dataset", "head-notes", "kind", "string", "mutableBy", "any"))
					d.deliver(notes)
					note := func(id string, seq int64, def ucStep, field, value string, upsert bool) ucStep {
						return defRebuildStep(ucTypeId, id, seq, crdt.Change{
							Dataset: notesOfType, DataVersion: ucPair(ucTypeId, def.ch.ChangeId),
							Records: []crdt.RecordChange{{Id: "r", Upsert: upsert,
								Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{field}, Payload: a.NewString(value)}}}},
						})
					}
					d.deliver(note("note", 30, notes, "title", "one", true))
					extra := datasetDefStep("field-extra", 31, "def", "field", "key", "extra", "dataset", "head-notes", "kind", "string", "mutableBy", "any")
					d.deliver(extra)
					d.deliver(note("edit", 32, extra, "extra", "two", false))
					d.deliver(defRebuildStep(obj, "create", 40, ucRow(obj, ucPair(ucTypeId, f.def.ch.ChangeId), true,
						crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, ucTypeId+"."+ucPropS, a.NewString("synced"))})))
					d.localSet(obj, ucTypeId, ucPropL, "mine")
					d.drain()
					check := func(at string) {
						assert.Equal(t, "one", f.noteField("r", "title"), at)
						assert.Equal(t, "two", f.noteField("r", "extra"), at)
						row := d.rawRow(obj)
						assert.Equal(t, "synced", row.GetString(ucTypeId, ucPropS), at)
						assert.Equal(t, "mine", row.GetString(ucTypeId, ucPropL), at)
						assert.Empty(t, countDetached(t, d.ctx, d.st), at)
					}
					check("before the rebuild")

					p := f.reopenProbed()
					stale := []string{ucTypeId}
					if objectStale {
						stale = append(stale, obj)
					}
					f.markStale(stale...)
					cutAtWrite(p, n)
					_, err := d.st.Get(d.ctx, ucTypeId)
					d.restart()
					d.st.stopSweep()
					order.recover(d)
					d.drain()
					check(fmt.Sprintf("cut at write %d", n))
					if err == nil || t.Failed() {
						return
					}
				}
			})
		}
	}
}

// An object captures its local values for its own rebuild. Its lookup of the
// type's properties starts before the type's rebuild freezes the type and
// reads after the wipe: the local value stays.
func TestDefinitionRebuild_LookupAcrossTheFreezeKeepsLocalValues(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverLocalValue()
	p := f.reopenProbed()
	f.markStale(ucTypeId, f.obj)

	crossed, finish := f.crossFreeze(p, func(name string) bool {
		return strings.HasSuffix(name, ucTypeId+"_properties") && cpCalledFrom("captureSharedRow")
	})

	got := make(chan error, 1)
	go func() { _, err := d.st.Get(d.ctx, f.obj); got <- err }()
	select {
	case err := <-got:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		require.Fail(t, "the object waits for the type")
	}
	require.True(t, crossed.Load(), "the lookup did not cross the freeze")
	finish()
	d.drain()
	assert.Equal(t, "mine", f.localValue())
}

// A lookup of the type's parts starts before the type's rebuild freezes the
// type and compiles after the wipe: it answers with the parts the type held.
func TestDefinitionRebuild_TypePartsAcrossTheFreezeAnswersTheFrozenParts(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverNotes()
	p := f.reopenProbed()
	f.markStale(ucTypeId)
	crossed, finish := f.crossFreeze(p, func(name string) bool {
		return strings.HasPrefix(name, ucTypeId+"_") && cpCalledFrom("TypeParts")
	})

	defs, err := d.st.DatasetDefs(d.ctx, ucTypeId)
	require.NoError(t, err)
	require.True(t, crossed.Load(), "the lookup did not cross the freeze")
	require.Len(t, defs, 1)
	assert.Equal(t, "notes", defs[0].Key)
	finish()
}

// A catalog refresh reads the type's row after a rebuild froze the type and
// wiped the row: the catalog keeps the entry it has.
func TestDefinitionRebuild_RefreshAcrossTheFreezeKeepsTheCatalogEntry(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverCounter()
	setXKey := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		ns := a.NewObject()
		ns.Set(typetype.FieldXKeyProp, a.NewString("x1"))
		v.Set(typetype.TypeId, ns)
		return v, true, nil
	})
	objects, err := d.db.Collection(d.ctx, ucSpaceId+"_"+SpaceObjectsCollection)
	require.NoError(t, err)
	_, err = objects.UpsertId(d.ctx, ucTypeId, setXKey)
	require.NoError(t, err)
	p := f.reopenProbed()
	require.Equal(t, "x1", d.st.catalog.snap.Load().xkeyByType[ucTypeId])
	objects, err = d.db.Collection(d.ctx, ucSpaceId+"_"+SpaceObjectsCollection)
	require.NoError(t, err)

	var crossed atomic.Bool
	p.onOpen(func(name string) {
		if !strings.HasSuffix(name, "_"+SpaceObjectsCollection) || !cpCalledFrom("readTypeXKey") || !crossed.CompareAndSwap(false, true) {
			return
		}
		assert.NoError(t, d.st.reg.Freeze(d.ctx, ucTypeId))
		assert.NoError(t, objects.DeleteId(d.ctx, ucTypeId))
	})
	require.True(t, d.st.refreshType(d.ctx, ucTypeId))
	require.True(t, crossed.Load(), "the refresh did not cross the freeze")
	assert.Equal(t, "x1", d.st.catalog.snap.Load().xkeyByType[ucTypeId])
}

// A freeze whose catalog refresh fails wipes nothing: the type stays listed
// with its definitions, and its next load rebuilds it.
func TestDefinitionRebuild_FreezeFailsWhenTheCatalogRefreshFails(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverCounter()
	p := f.reopenProbed()
	f.markStale(ucTypeId)
	p.failOpens(func(string) error {
		if cpCalledFrom("freezeDefinition") && cpCalledFrom("refreshType") {
			return errors.New("no read")
		}
		return nil
	})
	_, err := d.st.Get(d.ctx, ucTypeId)
	require.ErrorContains(t, err, "catalog refresh")
	p.failOpens(nil)
	assert.False(t, d.st.reg.IsFrozen(ucTypeId))
	assert.Equal(t, []string{ucTypeId}, f.listed())
	defs, err := d.st.DatasetDefs(d.ctx, ucTypeId)
	require.NoError(t, err)
	assert.Len(t, defs, 1)

	d.get(ucTypeId)
	assert.Empty(t, f.listed())
}

// The catalog misses a field whose refresh failed. A change of another
// object that waited for the field drains while the type is rebuilt: the
// frozen catalog holds the field and the value lands.
func TestDefinitionRebuild_DrainDuringTheFreezeKnowsEveryFrozenField(t *testing.T) {
	f := newDefRebuild(t)
	d := f.d
	f.deliverCounter()
	d.deliver(f.def)
	d.deliver(f.create)
	p := f.reopenProbed()
	_ = d.st.drainer.Close()

	a := &anyenc.Arena{}
	field := datasetDefStep("field-m", 23, "def", "field", "key", "m", "dataset", "head-notes", "kind", "number", "mutableBy", "any")
	d.deliver(defRebuildStep(f.obj, "setM", 30, crdt.Change{
		Dataset: notesOfType, DataVersion: ucPair(ucTypeId, field.ch.ChangeId),
		Records: []crdt.RecordChange{{Id: "c", Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"m"}, Payload: a.NewNumberInt(2)}}}},
	}))
	require.Len(t, countDetached(t, d.ctx, d.st), 1)
	// The refresh behind the field's apply fails: the catalog stays as it was.
	before := d.st.catalog.snap.Load()
	d.deliver(field)
	d.st.catalog.snap.Store(before)
	require.Len(t, countDetached(t, d.ctx, d.st), 1)

	start, finish := f.rebuildToWipe(p, func() error { return d.st.Reindex(d.ctx, ucTypeId) })
	start()
	require.True(t, d.st.reg.IsFrozen(ucTypeId))
	require.NoError(t, d.st.Drain(d.ctx))
	finish()
	d.drain()

	assert.Empty(t, countDetached(t, d.ctx, d.st))
	coll, ok, err := d.st.KeyedCollection(d.ctx, notesOfType)
	require.NoError(t, err)
	require.True(t, ok)
	doc, err := coll.FindId(d.ctx, f.obj+"/c")
	require.NoError(t, err)
	assert.Equal(t, 2, doc.Value().GetInt("m"))
}

// Two types cut after their wipe, stale objects with local values of both and
// changes parked on a third type. Loads, forced rebuilds, a drain and the
// resume run at once: every value is there at the end.
func TestDefinitionRebuild_ConcurrentRebuildsOfTwoCutTypes(t *testing.T) {
	const rounds, nObj, lateType = 8, 6, "typeLate"
	for r := range rounds {
		f := newDefRebuild(t)
		d := f.d
		a := &anyenc.Arena{}
		d.deliver(f.typ)
		d.deliver(f.def)
		d.deliver(defRebuildStep(ucTypeId, "defLocal", 4, ucPropDef(ucPropL, "pl", "local")))
		typ, def := otherTypeSteps(true)
		d.deliver(typ)
		d.deliver(def)
		late := defRebuildStep(lateType, "def", 21, ucPropDef("propZ", "pz", ""))
		d.deliver(defRebuildStep(lateType, "type", 20, ucTypeRow(lateType)))
		dv := types.EncodeDataVersion([]types.DataVersionPair{
			{TypeId: ucTypeId, ShortId: crdt.DeriveRecordId(f.def.ch.ChangeId)},
			{TypeId: lateType, ShortId: crdt.DeriveRecordId(late.ch.ChangeId)},
		})
		var objs []string
		for i := range nObj {
			o := fmt.Sprintf("obj%d", i)
			objs = append(objs, o)
			d.deliver(f.createOf(o))
			d.localSet(o, ucTypeId, ucPropL, "mine")
			d.localSet(o, defRebuildOtherType, "propU", "also")
			for k := range 2 {
				d.deliver(defRebuildStep(o, fmt.Sprintf("z%d", k), 30, ucRow(o, dv, false, crdt.Op{Type: crdt.OpSet,
					Payload: ucMulti(a, lateType+".propZ", a.NewString(fmt.Sprint(k)), ucTypeId+"."+ucPropS, a.NewString(fmt.Sprint(k)))})))
			}
		}
		d.localSet(ucTypeId, defRebuildOtherType, "propU", "own")
		_ = d.st.drainer.Close()
		d.deliver(late)
		require.Len(t, countDetached(t, d.ctx, d.st), 2*nObj)
		d.restart()
		f.markStale(objs...)
		f.cutAfterWipe(ucTypeId, defRebuildOtherType)

		var wg sync.WaitGroup
		rnd := rand.New(rand.NewPCG(uint64(r), 0))
		resumed := make(chan struct{})
		wg.Go(func() { defer close(resumed); d.st.ResumePendingDefinitions(d.ctx) })
		wg.Go(func() { _ = d.st.Drain(d.ctx) })
		all := append([]string{ucTypeId, defRebuildOtherType, lateType}, objs...)
		for range 24 {
			id, forced := all[rnd.IntN(len(all))], rnd.IntN(3) == 0
			delay := time.Duration(rnd.IntN(3000)) * time.Microsecond
			wg.Go(func() {
				time.Sleep(delay)
				if forced {
					<-resumed // the store is handed out after the resume
					_ = d.st.Reindex(d.ctx, id)
					return
				}
				_, _ = d.st.Get(d.ctx, id)
			})
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			require.Fail(t, "the rebuilds did not end")
		}
		for _, id := range all {
			d.get(id)
		}
		d.drain()
		d.drain()
		assert.Empty(t, countDetached(t, d.ctx, d.st))
		assert.Empty(t, f.listed())
		assert.False(t, d.st.reg.IsFrozen(ucTypeId) || d.st.reg.IsFrozen(defRebuildOtherType))
		assert.Equal(t, "own", d.rawRow(ucTypeId).GetString(defRebuildOtherType, "propU"))
		for _, o := range objs {
			row := d.rawRow(o)
			got := []string{row.GetString(anytype.TypeId, anytype.FieldType), row.GetString(ucTypeId, ucPropS), row.GetString(ucTypeId, ucPropL),
				row.GetString(defRebuildOtherType, "propU"), row.GetString(lateType, "propZ")}
			assert.Equal(t, []string{ucTypeId, "1", "mine", "also", "1"}, got, "round %d %s", r, o)
		}
		if t.Failed() {
			return
		}
	}
}
