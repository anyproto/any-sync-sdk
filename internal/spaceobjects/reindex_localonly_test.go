package spaceobjects

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/space"
)

// The contacts dataset has the tech-space identities dataset's shape:
// one synced key, device-local profile and sightings fields.
const (
	contactsDataset = "contacts"
	contactsStamp   = "contactsHandler-v1"
	auxDataset      = "aux"
	rebuildSpace    = "techA"
	rebuildObject   = "index-obj"
)

func contactsSchema() schema.Dataset {
	str := func() *schema.Schema { return schema.Leaf(schema.KindString) }
	return schema.Dataset{Fields: []schema.Field{
		{Id: "symKey", Schema: str(), Scope: schema.ScopeSynced},
		{Id: "name", Schema: str(), Scope: schema.ScopeLocal},
		{Id: "firstSeen", Schema: str(), Scope: schema.ScopeLocal},
		{Id: "spaceIds", Schema: &schema.Schema{Kind: schema.KindArray, Items: str()}, Scope: schema.ScopeLocal},
	}}
}

// contactsHandler accepts every write except refuseCreate's create and
// refuseDelete's delete, and derives firstSeen at create when derive is
// set.
type contactsHandler struct {
	refuseCreate string
	refuseDelete string
	derive       bool
}

func (contactsHandler) Init(context.Context) error { return nil }

func (h contactsHandler) BeforeCreate(_ *crdt.ChangeCtx, rec *crdt.RecordChange, sink *crdt.Sink) error {
	if rec.Id == h.refuseCreate {
		return crdt.ErrValidation
	}
	if h.derive {
		sink.Derive(crdt.Op{Type: crdt.OpSet, Path: []string{"firstSeen"}, Payload: (&anyenc.Arena{}).NewString("seen-at-create")})
	}
	return nil
}

func (contactsHandler) BeforeModify(*crdt.ChangeCtx, *crdt.RecordChange, *crdt.Op, *crdt.Sink) error {
	return nil
}

func (h contactsHandler) BeforeDelete(_ *crdt.ChangeCtx, rec *crdt.RecordChange, _ *crdt.Sink) error {
	if rec.Id == h.refuseDelete {
		return crdt.ErrValidation
	}
	return nil
}

// contactsRegs is one SDK build's registrations; a version change
// rebuilds the object on its next load.
type contactsRegs struct {
	auxVersion      int
	contactsVersion int
	handler         contactsHandler
}

// rebuildFixture is a tech-space store over one scripted object tree,
// reopened on the same database to change handler versions.
type rebuildFixture struct {
	t     *testing.T
	ctx   context.Context
	db    anystore.DB
	space *scriptSpace
	tree  *scriptTree
	store *Store
}

func newRebuildFixture(t *testing.T) *rebuildFixture {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "rebuild.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	sp := newScriptSpace()
	f := &rebuildFixture{t: t, ctx: ctx, db: db, space: sp, tree: sp.tree(rebuildObject)}
	// A synced change on the dataset whose version moves.
	f.synced(crdt.Change{Dataset: auxDataset, DataVersion: "aux-v1", ChangeId: "c-aux",
		Records: []crdt.RecordChange{{Id: "a1", Upsert: true, Ops: []crdt.Op{setOp("v", "x")}}}})
	return f
}

// reopen closes the current store and opens one with regs.
func (f *rebuildFixture) reopen(regs contactsRegs) {
	f.t.Helper()
	if f.store != nil {
		require.NoError(f.t, f.store.Close())
	}
	f.store = NewStore(StoreConfig{
		DB: f.db, SpaceId: rebuildSpace, DisableHistory: true,
		SystemDatasets: []SystemDataset{
			{Reg: crdt.HandlerReg{Name: auxDataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}, Version: regs.auxVersion}, DataVersion: "aux-v1"},
			{Reg: crdt.HandlerReg{Name: contactsDataset, Handler: regs.handler, Schema: contactsSchema(), Version: regs.contactsVersion}, DataVersion: contactsStamp},
		},
	})
	f.space.serve(f.t, f.store)
}

// load opens the object through the store, rebuilding it when stale.
func (f *rebuildFixture) load() *object.Object {
	f.t.Helper()
	obj, err := f.store.Get(f.ctx, rebuildObject)
	require.NoError(f.t, err)
	return obj
}

// staleObjects lists the objects the current store would rebuild.
func (f *rebuildFixture) staleObjects() []string {
	f.t.Helper()
	versions, err := f.store.handlerVersions()
	require.NoError(f.t, err)
	meta, err := f.store.metaCollection(f.ctx)
	require.NoError(f.t, err)
	ids, err := crdt.StaleObjects(f.ctx, meta, rebuildSpace, versions)
	require.NoError(f.t, err)
	return ids
}

// synced stores ch in the object's tree; loads replay it.
func (f *rebuildFixture) synced(ch crdt.Change) {
	f.t.Helper()
	if ch.DataVersion == "" {
		ch.DataVersion = contactsStamp
	}
	if ch.Dataset == "" {
		ch.Dataset = contactsDataset
	}
	f.tree.add(f.t, ch)
}

// addSpace records a sighting the way the identities directory does: a
// device-local $addToSet that creates the row when absent.
func (f *rebuildFixture) addSpace(obj *object.Object, recId, spaceId string) {
	f.t.Helper()
	res, err := obj.LocalSet(f.ctx, crdt.Change{Dataset: contactsDataset, DataVersion: contactsStamp,
		Records: []crdt.RecordChange{{Id: recId, Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpAddToSet, Path: []string{"spaceIds"}, Payload: (&anyenc.Arena{}).NewString(spaceId)},
		}}}})
	require.NoError(f.t, err)
	require.Empty(f.t, res.Rejections)
}

// row reads the stored document of recId, tombstones included; nil
// when absent.
func (f *rebuildFixture) row(recId string) *anyenc.Value {
	f.t.Helper()
	coll, err := f.store.OpenObjectCollection(f.ctx, rebuildObject, contactsDataset)
	if errors.Is(err, anystore.ErrCollectionNotFound) {
		return nil
	}
	require.NoError(f.t, err)
	doc, err := coll.FindId(f.ctx, recId)
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil
	}
	require.NoError(f.t, err)
	return anyenc.MustParse(doc.Value().MarshalTo(nil))
}

func setOp(field, value string) crdt.Op {
	return crdt.Op{Type: crdt.OpSet, Path: []string{field}, Payload: (&anyenc.Arena{}).NewString(value)}
}

func stringsOf(v *anyenc.Value, field string) []string {
	var out []string
	for _, e := range v.GetArray(field) {
		out = append(out, string(e.GetStringBytes()))
	}
	return out
}

// keysOf lists the top-level keys of v.
func keysOf(v *anyenc.Value) []string {
	obj, err := v.Object()
	if err != nil {
		return nil
	}
	var out []string
	obj.Visit(func(k []byte, _ *anyenc.Value) { out = append(out, string(k)) })
	return out
}

// A row that only local writes created survives a rebuild with its
// local values.
func TestRebuildLocalOnly_RowSurvivesWithItsLocalValues(t *testing.T) {
	f := newRebuildFixture(t)
	f.synced(crdt.Change{ChangeId: "c-alice", Records: []crdt.RecordChange{{Id: "alice", Upsert: true, Ops: []crdt.Op{setOp("symKey", "k-alice")}}}})
	f.reopen(contactsRegs{auxVersion: 1})
	f.addSpace(f.load(), "bob", "space-1")

	// The shape seen on a real store: system and local fields only, a
	// creation marker, no add seq.
	before := f.row("bob")
	require.NotNil(t, before)
	require.ElementsMatch(t, []string{crdt.IdField, crdt.VersionsKey, "_applySeq", "spaceIds"}, keysOf(before), "%s", before)
	require.NotNil(t, before.Get(crdt.VersionsKey, crdt.IdField), "%s", before)

	f.reopen(contactsRegs{auxVersion: 2})
	require.Equal(t, []string{rebuildObject}, f.staleObjects())
	f.load()

	after := f.row("bob")
	require.NotNil(t, after, "the row is recreated")
	assert.Nil(t, after.Get(crdt.DeletedAtField), "the row is live: %s", after)
	assert.Equal(t, []string{"space-1"}, stringsOf(after, "spaceIds"))
}

// A local value on a row the replay recreates comes back, and the row
// keeps the creation marker of its creating change.
func TestRebuildLocalOnly_LocalValueOnRecreatedRowIsRestored(t *testing.T) {
	f := newRebuildFixture(t)
	f.synced(crdt.Change{ChangeId: "c-alice", Records: []crdt.RecordChange{{Id: "alice", Upsert: true, Ops: []crdt.Op{setOp("symKey", "k-alice")}}}})
	f.reopen(contactsRegs{auxVersion: 1})
	f.addSpace(f.load(), "alice", "space-1")

	f.reopen(contactsRegs{auxVersion: 2})
	require.Equal(t, []string{rebuildObject}, f.staleObjects())
	f.load()

	after := f.row("alice")
	require.NotNil(t, after)
	assert.Equal(t, "k-alice", after.GetString("symKey"))
	assert.Equal(t, []string{"space-1"}, stringsOf(after, "spaceIds"))
	assert.Equal(t, f.tree.orderOf("c-alice"), after.GetString(crdt.VersionsKey, crdt.IdField))
}

// A row a synced delete removed stays a tombstone through a rebuild:
// one a synced change created, one only local writes created, and a
// local-only row whose delete only the new handler accepts.
func TestRebuildLocalOnly_DeletedRowStaysTombstone(t *testing.T) {
	f := newRebuildFixture(t)
	f.synced(crdt.Change{ChangeId: "c-carol", Records: []crdt.RecordChange{{Id: "carol", Upsert: true, Ops: []crdt.Op{setOp("symKey", "k-carol")}}}})
	f.reopen(contactsRegs{auxVersion: 1, contactsVersion: 1, handler: contactsHandler{refuseDelete: "erin"}})
	obj := f.load()
	for _, id := range []string{"carol", "dave", "erin"} {
		f.addSpace(obj, id, "space-1")
		f.synced(crdt.Change{ChangeId: "c-delete-" + id, Records: []crdt.RecordChange{{Id: id, Ops: []crdt.Op{{Type: crdt.OpDelete}}}}})
	}
	require.NoError(t, obj.ColdRestore(f.ctx))
	for _, id := range []string{"carol", "dave"} {
		require.NotNil(t, f.row(id).Get(crdt.DeletedAtField), "%s is deleted before the rebuild", id)
	}
	require.Equal(t, []string{"space-1"}, stringsOf(f.row("erin"), "spaceIds"), "erin's delete was refused")

	f.reopen(contactsRegs{auxVersion: 1, contactsVersion: 2})
	require.Equal(t, []string{rebuildObject}, f.staleObjects())
	f.load()

	for _, id := range []string{"carol", "dave", "erin"} {
		after := f.row(id)
		require.NotNil(t, after, id)
		assert.NotNil(t, after.Get(crdt.DeletedAtField), "%s stays a tombstone: %s", id, after)
		assert.Nil(t, after.Get("spaceIds"), "%s: %s", id, after)
		assert.Nil(t, after.Get("symKey"), "%s: %s", id, after)
	}
}

// A row whose creating change the new handler refuses does not come
// back holding only its local values.
func TestRebuildLocalOnly_RowWithLostCreateStaysAbsent(t *testing.T) {
	f := newRebuildFixture(t)
	f.synced(crdt.Change{ChangeId: "c-gina", Records: []crdt.RecordChange{{Id: "gina", Upsert: true, Ops: []crdt.Op{setOp("symKey", "k-gina")}}}})
	f.reopen(contactsRegs{auxVersion: 1, contactsVersion: 1})
	f.addSpace(f.load(), "gina", "space-1")
	require.Equal(t, "k-gina", f.row("gina").GetString("symKey"))

	f.reopen(contactsRegs{auxVersion: 1, contactsVersion: 2, handler: contactsHandler{refuseCreate: "gina"}})
	require.Equal(t, []string{rebuildObject}, f.staleObjects())
	f.load()

	assert.Nil(t, f.row("gina"), "no row of local values alone")
}

// Characterization of the `_ver` entries of restored local fields: a
// field the handler re-derives in the replay (firstSeen) and one only
// a local $addToSet writes (spaceIds, carrying a per-element set _ver node
// before the rebuild) both carry the restore's collapsed scalar version after a rebuild.
func TestRebuildLocalOnly_VerOfRestoredLocalFields(t *testing.T) {
	f := newRebuildFixture(t)
	f.synced(crdt.Change{ChangeId: "c-alice", Records: []crdt.RecordChange{{Id: "alice", Upsert: true, Ops: []crdt.Op{setOp("symKey", "k-alice")}}}})
	regs := contactsRegs{auxVersion: 1, handler: contactsHandler{derive: true}}
	f.reopen(regs)
	f.addSpace(f.load(), "alice", "space-1")
	created := f.tree.orderOf("c-alice")

	before := f.row("alice")
	require.Equal(t, created, before.GetString(crdt.VersionsKey, "firstSeen"), "%s", before)
	require.NotEmpty(t, crdt.GetRecordVersion(before, "spaceIds"), "%s", before)

	regs.auxVersion = 2
	f.reopen(regs)
	require.Equal(t, []string{rebuildObject}, f.staleObjects())
	f.load()

	after := f.row("alice")
	assert.Equal(t, "seen-at-create", after.GetString("firstSeen"))
	assert.Equal(t, []string{"space-1"}, stringsOf(after, "spaceIds"))
	restored := after.GetString(crdt.VersionsKey, "firstSeen")
	assert.Greater(t, restored, created, "the restore re-stamps the re-derived field: %s", after)
	assert.Equal(t, restored, after.GetString(crdt.VersionsKey, "spaceIds"), "%s", after)
}

func TestStore_ReindexPreservesLocalLeavesAndFencesMissing(t *testing.T) {
	f := newRebuildFixture(t)
	f.synced(crdt.Change{ChangeId: "c-alice", Records: []crdt.RecordChange{{Id: "alice", Upsert: true, Ops: []crdt.Op{setOp("symKey", "k-alice")}}}})
	f.reopen(contactsRegs{auxVersion: 1})
	obj := f.load()
	f.addSpace(obj, "alice", "space-1")
	f.addSpace(obj, "bob", "space-2")

	require.NoError(t, f.store.Reindex(f.ctx, rebuildObject))
	assert.Equal(t, "k-alice", f.row("alice").GetString("symKey"))
	assert.Equal(t, []string{"space-1"}, stringsOf(f.row("alice"), "spaceIds"))
	assert.Equal(t, []string{"space-2"}, stringsOf(f.row("bob"), "spaceIds"))

	err := f.store.Reindex(f.ctx, "missing-object")
	assert.ErrorIs(t, err, space.ErrObjectNotFound)
}
