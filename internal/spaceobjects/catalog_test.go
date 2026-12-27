package spaceobjects

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

const catTypeId = "type-notes"

// seedTypeObject writes a `__type__` row for typeId into the shared
// objects collection so the catalog's boot scan finds it.
func seedTypeObject(t *testing.T, ctx context.Context, db anystore.DB, spaceId, typeId string) {
	t.Helper()
	seedDefinitionObject(t, ctx, db, spaceId, typeId, typetype.MetaTypeMarker)
}

// seedDefinitionObject writes a definition row carrying `marker` in
// `any.type` — the one slot that tells a type object from a collection
// object.
func seedDefinitionObject(t *testing.T, ctx context.Context, db anystore.DB, spaceId, id, marker string) {
	t.Helper()
	coll, err := db.Collection(ctx, spaceId+"_"+SpaceObjectsCollection)
	require.NoError(t, err)
	a := &anyenc.Arena{}
	row := a.NewObject()
	row.Set("id", a.NewString(id))
	anyObj := a.NewObject()
	anyObj.Set(anytype.FieldType, a.NewString(marker))
	row.Set(anytype.TypeId, anyObj)
	require.NoError(t, coll.UpsertOne(ctx, row))
}

// seedDatasetDefs applies part+head+field records through a real defs
// controller so records carry proper `_ver` state. verPrefix keeps
// creation `_ver.id`s distinct across seeded type objects (real trees
// never share orderIds). The dataset is a records one keyed dsKey.
func seedDatasetDefs(t *testing.T, ctx context.Context, db anystore.DB, typeId, dsKey, verPrefix string) {
	t.Helper()
	seedModuleDefs(t, ctx, db, typeId, dsKey, types.RecordsModule, false, verPrefix)
}

// seedModuleDefs declares one part keyed dsKey carrying one dataset
// keyed dsKey of the given module (a records dataset also gets a
// `title` field).
func seedModuleDefs(t *testing.T, ctx context.Context, db anystore.DB, typeId, dsKey, module string, canonical bool, verPrefix string) {
	t.Helper()
	var markers []string
	if canonical {
		markers = append(markers, typetype.DefFieldCanonical)
	}
	seedDefs(t, ctx, db, typeId, dsKey, module, markers, verPrefix)
}

// seedSharedDatasetDefs declares a shared records dataset keyed dsKey.
func seedSharedDatasetDefs(t *testing.T, ctx context.Context, db anystore.DB, typeId, dsKey, verPrefix string) {
	t.Helper()
	seedDefs(t, ctx, db, typeId, dsKey, types.RecordsModule, []string{typetype.DefFieldPerSpace}, verPrefix)
}

// seedDefs is seedModuleDefs with the head's boolean markers spelled
// out.
func seedDefs(t *testing.T, ctx context.Context, db anystore.DB, typeId, dsKey, module string, markers []string, verPrefix string) {
	t.Helper()
	ctrl, err := crdt.NewController(ctx, typeId, db,
		crdt.HandlerReg{Name: typetype.DatasetDefs, Handler: typetype.DatasetDefsHandler{}, Schema: schema.Dataset{Dynamic: true}},
		crdt.HandlerReg{Name: typetype.ShortIdsDataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
	)
	require.NoError(t, err)
	a := &anyenc.Arena{}
	partId := typeId + "-part-" + dsKey
	part := a.NewObject()
	part.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindPart))
	part.Set(typetype.FieldKey, a.NewString(dsKey))
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: typeId, Dataset: typetype.DatasetDefs, ChangeId: "cd-part-" + typeId + dsKey,
		VersionId: crdt.VersionId(verPrefix + "0"), DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: partId, Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Payload: part}}}},
	}))
	head := a.NewObject()
	head.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindDataset))
	head.Set(typetype.FieldKey, a.NewString(dsKey))
	head.Set(typetype.DefFieldModule, a.NewString(module))
	head.Set(typetype.DefFieldPart, a.NewString(partId))
	for _, marker := range markers {
		head.Set(marker, a.NewTrue())
	}
	if module == types.RecordsModule {
		head.Set(typetype.DefFieldIdRule, a.NewString("user"))
	}
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: typeId, Dataset: typetype.DatasetDefs, ChangeId: "cd-head-" + typeId + dsKey,
		VersionId: crdt.VersionId(verPrefix + "1"), DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: typeId + "-head-" + dsKey, Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Payload: head}}}},
	}))
	if module == types.RecordsModule {
		field := a.NewObject()
		field.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindField))
		field.Set(typetype.DefFieldDataset, a.NewString(typeId+"-head-"+dsKey))
		field.Set(typetype.FieldKey, a.NewString("title"))
		field.Set(typetype.FieldKind, a.NewString("string"))
		require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
			ObjectId: typeId, Dataset: typetype.DatasetDefs, ChangeId: "cd-field-" + typeId + dsKey,
			VersionId: crdt.VersionId(verPrefix + "2"), DataVersion: typetype.DatasetDefsHandlerVersion,
			Records: []crdt.RecordChange{{Id: "field-" + typeId + dsKey, Upsert: true,
				Ops: []crdt.Op{{Type: crdt.OpSet, Payload: field}}}},
		}))
	}
	require.NoError(t, ctrl.CloseOwnedCollections())
}

// seedDatasetField commits one more field, mutable by anyone, of the
// dataset seedDatasetDefs declared, through a controller of its own:
// the store's catalog is not refreshed. It returns the shortId of the
// field's change.
func seedDatasetField(t *testing.T, ctx context.Context, db anystore.DB, typeId, dsKey, key, version string) string {
	t.Helper()
	ctrl, err := crdt.NewController(ctx, typeId, db,
		crdt.HandlerReg{Name: typetype.DatasetDefs, Handler: typetype.DatasetDefsHandler{}, Schema: schema.Dataset{Dynamic: true}},
		crdt.HandlerReg{Name: typetype.ShortIdsDataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
	)
	require.NoError(t, err)
	a := &anyenc.Arena{}
	field := a.NewObject()
	field.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindField))
	field.Set(typetype.DefFieldDataset, a.NewString(typeId+"-head-"+dsKey))
	field.Set(typetype.FieldKey, a.NewString(key))
	field.Set(typetype.FieldKind, a.NewString("string"))
	field.Set(typetype.DefFieldMutableBy, a.NewString(schema.MutableByAnyone.String()))
	changeId := "cd-field-" + typeId + dsKey + key
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: typeId, Dataset: typetype.DatasetDefs, ChangeId: changeId,
		VersionId: crdt.VersionId(version), DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: "field-" + typeId + dsKey + key, Upsert: true,
			Ops: []crdt.Op{{Type: crdt.OpSet, Payload: field}}}},
	}))
	require.NoError(t, ctrl.CloseOwnedCollections())
	return crdt.DeriveRecordId(changeId)
}

// fieldKeys lists the declared fields of a runtime dataset.
func fieldKeys(t *testing.T, store *Store, dataset string) []string {
	t.Helper()
	ds, ok := store.RuntimeDataset(dataset)
	require.True(t, ok)
	keys := make([]string, len(ds.Schema.Fields))
	for i, f := range ds.Schema.Fields {
		keys[i] = f.Id
	}
	return keys
}

// A definition's shortIds row commits before its apply refreshes the
// catalog. A drain that runs in between replays the changes that waited
// for the definition by a schema that holds it, compiled once for all
// of them.
func TestDrain_ReplaysByTheDefinitionsItFoundPresent(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "drain.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")
	sp := newScriptSpace()
	var compiles int
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: &openWatchDB{DB: db, onOpen: func(name string) error {
		if name == "spaceA_"+SpaceObjectsCollection {
			compiles++
		}
		return nil
	}}})
	t.Cleanup(func() { _ = store.Close() })
	sp.serve(t, store)

	added := crdt.DeriveRecordId("cd-field-" + catTypeId + "notes" + "two")
	waiting := map[string][]string{"obj-one": {"r1", "r2"}, "obj-two": {"r1"}}
	for objId, recs := range waiting {
		for _, rec := range recs {
			sp.tree(objId).add(t, crdt.Change{
				ChangeId: "c-" + objId + rec, Dataset: dataset,
				DataVersion: types.EncodeDataVersion([]types.DataVersionPair{{TypeId: catTypeId, ShortId: added}}),
				Records: []crdt.RecordChange{{Id: rec, Upsert: true, Ops: []crdt.Op{
					{Type: crdt.OpSet, Payload: anyenc.MustParseJson(`{"title":"t","two":"2"}`)},
				}}},
			})
		}
		_, err = store.Get(ctx, objId)
		require.NoError(t, err)
	}
	require.Len(t, countDetached(t, ctx, store), 3)

	require.Equal(t, added, seedDatasetField(t, ctx, db, catTypeId, "notes", "two", "a3"))
	require.Equal(t, []string{"title"}, fieldKeys(t, store, dataset), "the catalog is not refreshed yet")
	compiles = 0

	require.NoError(t, store.Drain(ctx))

	assert.Empty(t, countDetached(t, ctx, store))
	assert.Equal(t, []string{"title", "two"}, fieldKeys(t, store, dataset))
	assert.Equal(t, 1, compiles, "one compile of the type for its three rows")
	for objId, recs := range waiting {
		obj, err := store.Get(ctx, objId)
		require.NoError(t, err)
		for _, id := range recs {
			rec := obj.Controller().Get(ctx, dataset, id)
			require.NotNil(t, rec, "%s %s", objId, id)
			assert.Equal(t, "t", rec.GetString("title"))
			assert.Equal(t, "2", rec.GetString("two"))
		}
	}

	// A drain with nothing ready compiles nothing.
	require.NoError(t, store.Drain(ctx))
	assert.Equal(t, 1, compiles)
}

// openWatchDB asks onOpen before it opens a collection and returns its
// error instead. A catalog refresh opens the type's definitions for its
// compile, then the type rows once.
type openWatchDB struct {
	anystore.DB
	onOpen func(name string) error
}

func (d *openWatchDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if err := d.onOpen(name); err != nil {
		return nil, err
	}
	return d.DB.OpenCollection(ctx, name)
}

// A type whose definitions cannot be read is not compiled: the rows
// that waited for it stay parked until a drain compiles it.
func TestDrain_KeepsRowsOfATypeThatDidNotCompile(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "drain.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")
	sp := newScriptSpace()
	var down error
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: &openWatchDB{DB: db, onOpen: func(name string) error {
		if name == catTypeId+"_"+typetype.DatasetDefs {
			return down
		}
		return nil
	}}})
	t.Cleanup(func() { _ = store.Close() })
	sp.serve(t, store)
	added := crdt.DeriveRecordId("cd-field-" + catTypeId + "notes" + "two")
	sp.tree("obj-one").add(t, crdt.Change{
		ChangeId: "c-r1", Dataset: dataset,
		DataVersion: types.EncodeDataVersion([]types.DataVersionPair{{TypeId: catTypeId, ShortId: added}}),
		Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Payload: anyenc.MustParseJson(`{"title":"t","two":"2"}`)},
		}}},
	})
	_, err = store.Get(ctx, "obj-one")
	require.NoError(t, err)
	require.Len(t, countDetached(t, ctx, store), 1)
	seedDatasetField(t, ctx, db, catTypeId, "notes", "two", "a3")

	down = errors.New("down")
	require.NoError(t, store.Drain(ctx))
	require.Len(t, countDetached(t, ctx, store), 1)

	down = nil
	require.NoError(t, store.Drain(ctx))
	assert.Empty(t, countDetached(t, ctx, store))
	obj, err := store.Get(ctx, "obj-one")
	require.NoError(t, err)
	rec := obj.Controller().Get(ctx, dataset, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "2", rec.GetString("two"))
}

// A create and a change of the object's row wait for a field. The field
// lands, and a strict update of the same record parks behind the
// object's old controller. The type does not compile in one drain: the
// create is held back and every row of its object with it, so none
// replays ahead of the create.
func TestDrain_HoldsBackAllRowsOfAnObjectWhoseTypeDidNotCompile(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "drain.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")
	sp := newScriptSpace()
	var down error
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: &openWatchDB{DB: db, onOpen: func(name string) error {
		if name == catTypeId+"_"+typetype.DatasetDefs {
			return down
		}
		return nil
	}}})
	t.Cleanup(func() { _ = store.Close() })
	// The drains below are the only ones.
	require.NoError(t, store.drainer.Close())
	sp.serve(t, store)
	added := crdt.DeriveRecordId("cd-field-" + catTypeId + "notes" + "two")
	change := func(id string, upsert bool, payload string) crdt.Change {
		return crdt.Change{
			ChangeId: id, Dataset: dataset,
			DataVersion: types.EncodeDataVersion([]types.DataVersionPair{{TypeId: catTypeId, ShortId: added}}),
			Records: []crdt.RecordChange{{Id: "r1", Upsert: upsert, Ops: []crdt.Op{
				{Type: crdt.OpSet, Payload: anyenc.MustParseJson(payload)},
			}}},
		}
	}
	tree := sp.tree("obj-one")
	tree.add(t, change("c-1-create", true, `{"title":"t","two":"2"}`))
	tree.add(t, crdt.Change{
		ChangeId: "c-1-row", Dataset: properties.Dataset,
		DataVersion: types.EncodeDataVersion([]types.DataVersionPair{{TypeId: catTypeId, ShortId: added}}),
		Records: []crdt.RecordChange{{Id: "obj-one", Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Payload: anyenc.MustParseJson(`{"any.name":"n"}`)},
		}}},
	})
	obj, err := store.Get(ctx, "obj-one")
	require.NoError(t, err)
	seedDatasetField(t, ctx, db, catTypeId, "notes", "two", "a3")
	require.True(t, store.refreshType(ctx, catTypeId))
	tree.add(t, change("c-2-update", false, `{"two":"3"}`))
	require.NoError(t, obj.Update(tree))
	pending := map[string]int{}
	require.NoError(t, store.IterDetached(ctx, func(row DetachedRow) bool {
		pending[row.ChangeId] = len(row.Pending)
		return true
	}))
	require.Len(t, pending, 3)
	require.Equal(t, 1, pending["c-1-create"])
	require.Equal(t, 1, pending["c-1-row"])

	down = errors.New("down")
	require.NoError(t, store.Drain(ctx))
	require.Len(t, countDetached(t, ctx, store), 3)

	down = nil
	require.NoError(t, store.Drain(ctx))
	require.Empty(t, countDetached(t, ctx, store))
	obj, err = store.Get(ctx, "obj-one")
	require.NoError(t, err)
	rec := obj.Controller().Get(ctx, dataset, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "3", rec.GetString("two"))
}

// Property definitions are read where they are stored: a drain whose
// ready rows are all of the objects dataset compiles no type.
func TestDrain_CompilesNothingForRowsOfTheObjectsDataset(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "drain.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	sp := newScriptSpace()
	var compiles int
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: &openWatchDB{DB: db, onOpen: func(name string) error {
		if name == catTypeId+"_"+typetype.DatasetDefs {
			compiles++
		}
		return nil
	}}})
	t.Cleanup(func() { _ = store.Close() })
	sp.serve(t, store)
	const shortId = "s-late"
	dv := types.EncodeDataVersion([]types.DataVersionPair{{TypeId: catTypeId, ShortId: shortId}})
	sp.tree("obj-one").add(t, makeTicketChange("obj-one", 0, catTypeId, dv))
	_, err = store.Get(ctx, "obj-one")
	require.NoError(t, err)
	require.Len(t, countDetached(t, ctx, store), 1)
	shortIds, err := db.Collection(ctx, catTypeId+"_"+typetype.ShortIdsDataset)
	require.NoError(t, err)
	require.NoError(t, shortIds.UpsertOne(ctx, anyenc.MustParseJson(`{"id":"`+shortId+`","_ver":{"id":"v1"}}`)))
	compiles = 0

	require.NoError(t, store.Drain(ctx))

	assert.Empty(t, countDetached(t, ctx, store))
	assert.Zero(t, compiles)
}

// A change names two fields. Both are stored, the catalog holds the
// first: the object's controller is behind the catalog and the change
// parks waiting for no pair. The drain compiles the owner of the
// change's dataset and replays by both fields.
func TestDrain_ReplaysARowThatWaitedForNoPairByItsDatasetOwner(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "drain.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")
	sp := newScriptSpace()
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: db})
	t.Cleanup(func() { _ = store.Close() })
	// The drain below is the only one.
	require.NoError(t, store.drainer.Close())
	sp.serve(t, store)
	tree := sp.tree("obj-one")
	obj, err := store.Get(ctx, "obj-one")
	require.NoError(t, err)
	two := seedDatasetField(t, ctx, db, catTypeId, "notes", "two", "a3")
	require.True(t, store.refreshType(ctx, catTypeId))
	three := seedDatasetField(t, ctx, db, catTypeId, "notes", "three", "a4")
	require.Equal(t, []string{"title", "two"}, fieldKeys(t, store, dataset), "the catalog lacks the second field")
	tree.add(t, crdt.Change{
		ChangeId: "c-r1", Dataset: dataset,
		DataVersion: types.EncodeDataVersion([]types.DataVersionPair{{TypeId: catTypeId, ShortId: two}, {TypeId: catTypeId, ShortId: three}}),
		Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Payload: anyenc.MustParseJson(`{"title":"t","two":"2","three":"3"}`)},
		}}},
	})
	require.NoError(t, obj.Update(tree))
	var pending []int
	require.NoError(t, store.IterDetached(ctx, func(row DetachedRow) bool {
		pending = append(pending, len(row.Pending))
		return true
	}))
	require.Equal(t, []int{0}, pending)

	require.NoError(t, store.Drain(ctx))

	assert.Empty(t, countDetached(t, ctx, store))
	obj, err = store.Get(ctx, "obj-one")
	require.NoError(t, err)
	rec := obj.Controller().Get(ctx, dataset, "r1")
	require.NotNil(t, rec)
	assert.Equal(t, "2", rec.GetString("two"))
	assert.Equal(t, "3", rec.GetString("three"))
}

// A refresh whose ctx ends after its compile swaps nothing: the reads
// that follow the compile answer an ended ctx with no key and no
// bundles.
func TestCatalog_RefreshWithAnEndedContextSwapsNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "refresh.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")
	var armed atomic.Bool
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: &openWatchDB{DB: db, onOpen: func(name string) error {
		if name == "spaceA_"+SpaceObjectsCollection && armed.Load() {
			cancel()
		}
		return nil
	}}})
	t.Cleanup(func() { _ = store.Close() })
	seedDatasetField(t, ctx, db, catTypeId, "notes", "two", "a3")

	armed.Store(true)
	stored := store.refreshType(ctx, catTypeId)

	assert.False(t, stored)
	assert.Equal(t, []string{"title"}, fieldKeys(t, store, dataset))
	assert.True(t, store.refreshType(context.Background(), catTypeId))
	assert.Equal(t, []string{"title", "two"}, fieldKeys(t, store, dataset))
}

// A refresh that read a type's older definitions does not store them
// over a refresh that read newer ones.
func TestCatalog_RefreshKeepsTheNewerCompile(t *testing.T) {
	ctx := context.Background()
	inner, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "refresh.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })
	seedTypeObject(t, ctx, inner, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, inner, catTypeId, "notes", "a")
	dataset := types.CollectionName(catTypeId, "notes")
	// The first refresh stops between its compile and its swap.
	var armed atomic.Bool
	reached, release := make(chan struct{}), make(chan struct{})
	store := NewStore(StoreConfig{SpaceId: "spaceA", DB: &openWatchDB{DB: inner, onOpen: func(name string) error {
		if name == "spaceA_"+SpaceObjectsCollection && armed.CompareAndSwap(true, false) {
			close(reached)
			<-release
		}
		return nil
	}}})
	t.Cleanup(func() { _ = store.Close() })
	require.Equal(t, []string{"title"}, fieldKeys(t, store, dataset))

	armed.Store(true)
	older, newer := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(older)
		store.refreshType(ctx, catTypeId)
	}()
	// A failed check below leaves no refresh stopped with the lock.
	releaseOlder := sync.OnceFunc(func() { close(release) })
	defer func() {
		releaseOlder()
		<-older
	}()
	select {
	case <-reached:
	case <-older:
		require.FailNow(t, "the refresh did not read the type rows")
	}
	seedDatasetField(t, ctx, inner, catTypeId, "notes", "two", "a3")
	go func() {
		defer close(newer)
		store.refreshType(ctx, catTypeId)
	}()
	// The second refresh waits for the first: the pause only lets one
	// that does not wait store first.
	select {
	case <-newer:
	case <-time.After(50 * time.Millisecond):
	}
	releaseOlder()
	<-older
	<-newer

	assert.Equal(t, []string{"title", "two"}, fieldKeys(t, store, dataset))
}

func TestCatalog_BootScanAndBuildRegs(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "cat.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	coll := types.CollectionName(catTypeId, "notes")

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })

	ds, ok := store.RuntimeDataset(coll)
	require.True(t, ok, "boot scan must pick the runtime dataset up")
	assert.Equal(t, catTypeId, ds.TypeId)
	assert.Equal(t, "notes", ds.Key)
	assert.Equal(t, schema.IdUser, ds.Schema.IdRule)
	_, bare := store.RuntimeDataset("notes")
	assert.False(t, bare, "the bare key is not a collection")

	owners, ok := store.DatasetOwners(coll)
	require.True(t, ok)
	assert.Equal(t, []string{catTypeId}, owners)

	regs, _, err := store.buildRegs()
	require.NoError(t, err)
	var found bool
	for _, reg := range regs {
		if reg.Name == coll {
			found = true
			_, isSchemaHandler := reg.Handler.(*crdt.SchemaHandler)
			assert.True(t, isSchemaHandler)
		}
	}
	assert.True(t, found, "buildRegs must include the runtime dataset")

	// A write names the owning type's latest shortId.
	dv, err := store.DataVersionForChange(ctx, &crdt.Change{Dataset: coll})
	require.NoError(t, err)
	assert.Contains(t, dv, catTypeId+":")

	// Discovery lists it under its owner and module.
	var listed bool
	for _, ns := range store.Schemas() {
		if ns.Name == coll {
			listed = true
			assert.Equal(t, []string{catTypeId}, ns.Owners)
			assert.Equal(t, types.RecordsModule, ns.Module)
		}
	}
	assert.True(t, listed)

	// The compiled parts view is reachable through the store.
	ct, err := store.TypeParts(ctx, catTypeId)
	require.NoError(t, err)
	require.Len(t, ct.Parts, 1)
	assert.Equal(t, "notes", ct.Parts[0].Key)
}

// markerRowIds lists the ids a live-rows filter selects from the shared
// objects collection.
func markerRowIds(t *testing.T, ctx context.Context, db anystore.DB, spaceId string, f query.Filter) []string {
	t.Helper()
	coll, err := db.Collection(ctx, spaceId+"_"+SpaceObjectsCollection)
	require.NoError(t, err)
	iter, err := coll.Find(f).Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var out []string
	for iter.Next() {
		doc, derr := iter.Doc()
		require.NoError(t, derr)
		out = append(out, doc.Value().GetString("id"))
	}
	require.NoError(t, iter.Err())
	slices.Sort(out)
	return out
}

// A collection carries properties only: its `__collection__` row is not
// a type, so the boot scan skips it and nothing it declares reaches the
// parts catalog. LiveCollectionRowsFilter is the mirror selector, and
// both filters exclude tombstones.
func TestCatalog_CollectionRowIsNotAType(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "coll.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const collId = "coll-shelf"
	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDefinitionObject(t, ctx, db, "spaceA", collId, collectiontype.MetaMarker)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	// Defs written under a collection id are never compiled — the id is
	// not scanned as a type.
	seedDatasetDefs(t, ctx, db, collId, "notes", "b")

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })

	ids, err := store.catalogTypeIds(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{catTypeId}, ids, "only `__type__` rows are types")

	_, ok := store.RuntimeDataset(types.CollectionName(catTypeId, "notes"))
	assert.True(t, ok)
	_, ok = store.RuntimeDataset(types.CollectionName(collId, "notes"))
	assert.False(t, ok, "a collection row contributes no runtime dataset")
	assert.False(t, store.catalogHasType(collId))

	// The two filters partition the definition rows.
	assert.Equal(t, []string{catTypeId}, markerRowIds(t, ctx, db, "spaceA", LiveTypeRowsFilter))
	assert.Equal(t, []string{collId}, markerRowIds(t, ctx, db, "spaceA", LiveCollectionRowsFilter))

	// A tombstoned collection row leaves the live set.
	objs, err := db.Collection(ctx, "spaceA_"+SpaceObjectsCollection)
	require.NoError(t, err)
	a := &anyenc.Arena{}
	row := a.NewObject()
	row.Set("id", a.NewString(collId))
	anyObj := a.NewObject()
	anyObj.Set(anytype.FieldType, a.NewString(collectiontype.MetaMarker))
	row.Set(anytype.TypeId, anyObj)
	row.Set(crdt.DeletedAtField, a.NewNumberInt(1))
	require.NoError(t, objs.UpsertOne(ctx, row))
	assert.Empty(t, markerRowIds(t, ctx, db, "spaceA", LiveCollectionRowsFilter))
}

// Classify is what tells the local write pre-flight which slot an id
// belongs in: registered and reserved ids, then the live definition
// rows. A tombstone, a plain object and an unknown id are all unknown —
// the definition may simply not have synced yet.
func TestStore_Classify(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "classify.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	seedDefinitionObject(t, ctx, db, "spaceA", "live-type", typetype.MetaTypeMarker)
	seedDefinitionObject(t, ctx, db, "spaceA", "live-coll", collectiontype.MetaMarker)
	seedDefinitionObject(t, ctx, db, "spaceA", "plain", "live-type")

	store := NewStore(StoreConfig{
		DB: db, SpaceId: "spaceA",
		ExtTypes: []handler.Type{{Id: "reg-type"}}, ExtCollections: []handler.Collection{{Id: "reg-coll"}},
	})
	t.Cleanup(func() { _ = store.Close() })

	for id, want := range map[string]properties.OwnerKind{
		anytype.TypeId:        properties.OwnerType,
		typetype.TypeId:       properties.OwnerType,
		collectiontype.TypeId: properties.OwnerType,
		"reg-type":            properties.OwnerType,
		"reg-coll":            properties.OwnerCollection,
		"live-type":           properties.OwnerType,
		"live-coll":           properties.OwnerCollection,
		"plain":               properties.OwnerUnknown,
		"not-synced-yet":      properties.OwnerUnknown,
		"":                    properties.OwnerUnknown,
	} {
		got, err := store.Classify(ctx, id)
		require.NoError(t, err, id)
		assert.Equal(t, want, got, id)
	}

	// A tombstoned definition stops resolving.
	a := &anyenc.Arena{}
	objs, err := db.Collection(ctx, "spaceA_"+SpaceObjectsCollection)
	require.NoError(t, err)
	row := a.NewObject()
	row.Set("id", a.NewString("live-coll"))
	anyObj := a.NewObject()
	anyObj.Set(anytype.FieldType, a.NewString(collectiontype.MetaMarker))
	row.Set(anytype.TypeId, anyObj)
	row.Set(crdt.DeletedAtField, a.NewNumberInt(1))
	require.NoError(t, objs.UpsertOne(ctx, row))
	got, err := store.Classify(ctx, "live-coll")
	require.NoError(t, err)
	assert.Equal(t, properties.OwnerUnknown, got)
}

func TestCatalog_RefreshTypeAddsAndRemoves(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "cat.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })
	coll := types.CollectionName(catTypeId, "notes")
	_, ok := store.RuntimeDataset(coll)
	require.False(t, ok)

	// Defs land after store open (the inbound-sync order): refreshType
	// picks them up without a store reopen.
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	store.refreshType(ctx, catTypeId)
	_, ok = store.RuntimeDataset(coll)
	require.True(t, ok)

	// Another type declaring the same key gets its own collection —
	// namespacing makes cross-type conflicts impossible.
	seedDatasetDefs(t, ctx, db, "type-other", "notes", "b")
	store.refreshType(ctx, "type-other")
	other, ok := store.RuntimeDataset(types.CollectionName("type-other", "notes"))
	require.True(t, ok)
	assert.Equal(t, "type-other", other.TypeId)
	ds, ok := store.RuntimeDataset(coll)
	require.True(t, ok)
	assert.Equal(t, catTypeId, ds.TypeId)
}

func TestControllerStaleFor_RemovedDataset(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "stale.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	seedTypeObject(t, ctx, db, "spaceA", catTypeId)
	seedDatasetDefs(t, ctx, db, catTypeId, "notes", "a")
	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })
	coll := types.CollectionName(catTypeId, "notes")

	regs, _, err := store.buildRegs()
	require.NoError(t, err)
	ctrl, err := crdt.NewController(ctx, "obj-X", db, regs...)
	require.NoError(t, err)

	require.False(t, store.controllerStaleFor(ctrl, coll), "fresh reg matches catalog rev")

	// Definition removed: the resident controller (still carrying the
	// reg) must go stale so it stops applying what fresh peers park.
	headColl, err := db.Collection(ctx, catTypeId+"_datasets")
	require.NoError(t, err)
	require.NoError(t, headColl.DeleteId(ctx, catTypeId+"-head-notes"))
	store.refreshType(ctx, catTypeId)
	_, known := store.RuntimeDataset(coll)
	require.False(t, known)
	assert.True(t, store.controllerStaleFor(ctrl, coll))
}

func TestGate_ParksUnknownDatasetChange(t *testing.T) {
	ctx, store := gateStore(t)

	// Controller without the `notes` dataset (the stale-reg case).
	ctrl, err := crdt.NewController(ctx, "obj-X", store.db,
		crdt.HandlerReg{Name: "known", Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
	require.NoError(t, err)

	gate := store.gateFor("obj-X", ctrl)
	ch := gateChange("legacy-version-string")
	ch.Dataset = "notes"
	verdict, err := gate(ctx, ch, []byte("payload"))
	require.NoError(t, err)
	assert.True(t, verdict.Park, "unknown-dataset change must park, not stall")
	require.NoError(t, verdict.ParkInTx(ctx))
	rows := countDetached(t, ctx, store)
	require.Len(t, rows, 1)

	// A change for a registered dataset still passes.
	ch2 := gateChange("legacy-version-string2")
	ch2.Dataset = "known"
	verdict, err = gate(ctx, ch2, []byte("payload"))
	require.NoError(t, err)
	assert.False(t, verdict.Park)
}

// The fields of a dataset arrive after its head. Meanwhile its records park
// and every other object loads; a record lands once the field it writes is
// declared.
func TestCatalog_RecordsWaitForTheFieldsOfTheirDataset(t *testing.T) {
	notes := types.CollectionName(ucTypeId, "notes")
	for name, restart := range map[string]bool{"no restart": false, "restart": true} {
		t.Run(name, func(t *testing.T) {
			d := newUCDev(t, "d", nil)
			a := &anyenc.Arena{}
			create := func(obj string, seq int64) ucStep {
				return defRebuildStep(obj, "create", seq, ucRow(obj, "", true, crdt.Op{Type: crdt.OpSet,
					Payload: ucMulti(a, anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId))}))
			}
			field := datasetDefStep("field-text", 40, "def", "field", "key", "text", "dataset", "head-notes", "kind", "string")
			d.deliver(defRebuildStep(ucTypeId, "type", 1, ucTypeRow(ucTypeId)))
			d.deliver(datasetDefStep("part-notes", 20, "def", "part", "key", "notes"))
			d.deliver(datasetDefStep("head-notes", 21, "def", "dataset", "key", "notes", "part", "part-notes",
				"module", types.RecordsModule, "idRule", "user"))
			d.deliver(create(ucObjs[0], 30))
			d.deliver(defRebuildStep(ucObjs[0], "record", 31, crdt.Change{
				Dataset: notes, DataVersion: ucPair(ucTypeId, field.ch.ChangeId),
				Records: []crdt.RecordChange{{Id: "r1", Upsert: true,
					Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"text"}, Payload: a.NewString("kept")}}}},
			}))
			if restart {
				d.restart()
			}
			require.True(t, d.st.catalogHasType(ucTypeId))
			d.deliver(create(ucObjs[1], 32))
			d.drain()
			require.Len(t, countDetached(t, d.ctx, d.st), 1)
			defs, err := d.st.DatasetDefs(d.ctx, ucTypeId)
			require.NoError(t, err)
			require.Len(t, defs, 1)
			assert.True(t, defs[0].Invalid)
			assert.False(t, d.st.DatasetRegistered(notes))

			d.deliver(field)
			d.drain()
			require.Empty(t, countDetached(t, d.ctx, d.st))
			obj, err := d.st.GetCurrent(d.ctx, ucObjs[0], notes)
			require.NoError(t, err)
			rec := obj.Controller().Get(d.ctx, notes, "r1")
			require.NotNil(t, rec)
			assert.Equal(t, "kept", rec.GetString("text"))
			assert.Empty(t, d.rejKeys(ucObjs[0]))
		})
	}
}

// blocksHandler is a stateless module handler whose identity the tests
// can recognise on a registration.
type blocksHandler struct {
	crdt.DefaultHandler
	inst handler.ModuleInstance
}

func (blocksHandler) Init(context.Context) error { return nil }

func testModule() handler.Module {
	return handler.Module{
		Name:        "blocks",
		Canonical:   "blocks_shared",
		DataVersion: "blocks-v1",
		Properties: []handler.PropertyDecl{
			{Id: "count", Name: "Count", Kind: handler.PropertyKindNumber, Scope: handler.ScopeLocal},
		},
		New: func(inst handler.ModuleInstance) handler.Dataset {
			return handler.Dataset{
				Handler: blocksHandler{inst: inst},
				Schema:  handler.Schema{Dynamic: true},
			}
		},
	}
}

// A module registers its canonical collection on every controller
// before any type declares it, owner sets follow the catalog, and a
// namespaced instance is served by the module's handler rather than
// the generic schema handler.
func TestCatalog_ModuleCanonicalAndInstances(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "mod.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", Modules: []handler.Module{testModule()}})
	t.Cleanup(func() { _ = store.Close() })

	regs, _, err := store.buildRegs()
	require.NoError(t, err)
	var canonical *crdt.HandlerReg
	for i := range regs {
		if regs[i].Name == "blocks_shared" {
			canonical = &regs[i]
		}
	}
	require.NotNil(t, canonical, "the canonical collection registers statically")
	bh, ok := canonical.Handler.(blocksHandler)
	require.True(t, ok)
	assert.True(t, bh.inst.Canonical)
	assert.Equal(t, "blocks_shared", bh.inst.Collection)
	dv, err := store.DataVersionForChange(ctx, &crdt.Change{Dataset: "blocks_shared"})
	require.NoError(t, err)
	assert.Equal(t, "blocks-v1", dv)

	owners, gated := store.DatasetOwners("blocks_shared")
	require.True(t, gated, "a canonical collection is always gated")
	assert.Empty(t, owners, "nothing declares it yet")
	assert.Empty(t, store.ModuleGrants(map[string]struct{}{"type-a": {}}))

	// Type A declares the canonical dataset; type B a namespaced
	// instance.
	seedTypeObject(t, ctx, db, "spaceA", "type-a")
	seedTypeObject(t, ctx, db, "spaceA", "type-b")
	seedModuleDefs(t, ctx, db, "type-a", "blocks_shared", "blocks", true, "a")
	seedModuleDefs(t, ctx, db, "type-b", "notes", "blocks", false, "b")
	store.refreshType(ctx, "type-a")
	store.refreshType(ctx, "type-b")

	owners, _ = store.DatasetOwners("blocks_shared")
	assert.Equal(t, []string{"type-a"}, owners)
	inst := types.CollectionName("type-b", "notes")
	owners, gated = store.DatasetOwners(inst)
	require.True(t, gated)
	assert.Equal(t, []string{"type-b"}, owners)

	regs, _, err = store.buildRegs()
	require.NoError(t, err)
	var instReg *crdt.HandlerReg
	for i := range regs {
		if regs[i].Name == inst {
			instReg = &regs[i]
		}
	}
	require.NotNil(t, instReg, "the namespaced instance registers")
	bh, ok = instReg.Handler.(blocksHandler)
	require.True(t, ok, "served by the module, not the schema handler")
	assert.Equal(t, "type-b", bh.inst.TypeId)
	assert.Equal(t, "notes", bh.inst.Key)
	assert.False(t, bh.inst.Canonical)
	assert.NotEmpty(t, instReg.SchemaRev)

	// The module namespace is granted off either declaration kind.
	assert.Equal(t, []string{"blocks"}, store.ModuleGrants(map[string]struct{}{"type-a": {}}))
	assert.Equal(t, []string{"blocks"}, store.ModuleGrants(map[string]struct{}{"type-b": {}}))
	assert.Empty(t, store.ModuleGrants(map[string]struct{}{"type-c": {}}))
	assert.Equal(t, "blocks", store.counterNamespace("blocks_shared"))
	assert.Equal(t, "blocks", store.counterNamespace(inst))
	props, ok := store.Registry().PropsOf("blocks")
	require.True(t, ok, "the module's properties resolve as a namespace")
	require.Len(t, props, 1)
	assert.Equal(t, "count", props[0].Id)

	// Discovery: the canonical carries its owner set, the instance its
	// module.
	var sawCanonical, sawInst bool
	for _, ns := range store.Schemas() {
		switch ns.Name {
		case "blocks_shared":
			sawCanonical = true
			assert.Equal(t, []string{"type-a"}, ns.Owners)
			assert.Equal(t, "blocks", ns.Module)
		case inst:
			sawInst = true
			assert.Equal(t, []string{"type-b"}, ns.Owners)
			assert.Equal(t, "blocks", ns.Module)
		}
	}
	assert.True(t, sawCanonical && sawInst)

	// A withdrawn canonical declaration drops the owner; the
	// registration stays.
	headColl, err := db.Collection(ctx, "type-a_datasets")
	require.NoError(t, err)
	require.NoError(t, headColl.DeleteId(ctx, "type-a-head-blocks_shared"))
	store.refreshType(ctx, "type-a")
	owners, gated = store.DatasetOwners("blocks_shared")
	assert.True(t, gated)
	assert.Empty(t, owners)
}

// A write to a module's dataset in a type's own collection names the
// dataset's head, the removals of the type's dataset definitions and
// the latest definition.
func TestCatalog_NamespacedModuleDatasetNamesHeadsAndRemovals(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "mod-stamp.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	const typeId = "type-b"
	seedTypeObject(t, ctx, db, "spaceA", typeId)
	seedModuleDefs(t, ctx, db, typeId, "notes", "blocks", false, "b")
	seedDatasetDefs(t, ctx, db, typeId, "log", "c")
	ctrl, err := crdt.NewController(ctx, typeId, db,
		crdt.HandlerReg{Name: typetype.DatasetDefs, Handler: typetype.DatasetDefsHandler{}, Schema: schema.Dataset{Dynamic: true}},
		crdt.HandlerReg{Name: typetype.ShortIdsDataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
	)
	require.NoError(t, err)
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: typeId, Dataset: typetype.DatasetDefs, ChangeId: "cd-remove-field",
		VersionId: "c3", DataVersion: typetype.DatasetDefsHandlerVersion,
		Records: []crdt.RecordChange{{Id: "field-" + typeId + "log", Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	}))
	require.NoError(t, ctrl.CloseOwnedCollections())
	seedDatasetDefs(t, ctx, db, typeId, "extra", "d")

	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", Modules: []handler.Module{testModule()}})
	t.Cleanup(func() { _ = store.Close() })
	inst := types.CollectionName(typeId, "notes")
	compiled, ok := store.RuntimeDataset(inst)
	require.True(t, ok)
	require.Equal(t, "blocks", compiled.Module)

	head := crdt.DeriveRecordId("cd-head-" + typeId + "notes")
	removal := crdt.DeriveRecordId("cd-remove-field")
	latest := crdt.DeriveRecordId("cd-field-" + typeId + "extra")
	assert.ElementsMatch(t, []string{head, removal}, compiled.ShortIds)
	dv, err := store.DataVersionForChange(ctx, &crdt.Change{Dataset: inst, Records: []crdt.RecordChange{{
		Id: "b1", Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"text"}, Payload: anyenc.MustParseJson(`"x"`)}},
	}}})
	require.NoError(t, err)
	pairs, err := types.ParseDataVersion(dv)
	require.NoError(t, err)
	assert.ElementsMatch(t, []types.DataVersionPair{
		{TypeId: typeId, ShortId: head}, {TypeId: typeId, ShortId: removal}, {TypeId: typeId, ShortId: latest},
	}, pairs)
}

func TestValidateExternalModules(t *testing.T) {
	good := testModule()
	canonicalOnly := testModule()
	canonicalOnly.Name = "chatty"
	canonicalOnly.Canonical = "chatty_shared"
	canonicalOnly.CanonicalOnly = true
	noCanonical := testModule()
	noCanonical.Name = "plain"
	noCanonical.Canonical = ""
	noCanonical.DataVersion = ""
	require.NoError(t, ValidateExternalModules(nil, []handler.Module{good, canonicalOnly, noCanonical}))

	bad := func(mut func(m *handler.Module)) handler.Module {
		m := testModule()
		mut(&m)
		return m
	}
	cases := []struct {
		name  string
		types []handler.Type
		mods  []handler.Module
	}{
		{"empty name", nil, []handler.Module{bad(func(m *handler.Module) { m.Name = "" })}},
		{"bad slug", nil, []handler.Module{bad(func(m *handler.Module) { m.Name = "Blocks" })}},
		{"records reserved", nil, []handler.Module{bad(func(m *handler.Module) { m.Name = "records" })}},
		{"reserved type id", nil, []handler.Module{bad(func(m *handler.Module) { m.Name = "any" })}},
		{"type id collision", []handler.Type{{Id: "blocks"}}, []handler.Module{good}},
		{"duplicate", nil, []handler.Module{good, good}},
		{"nil New", nil, []handler.Module{bad(func(m *handler.Module) { m.New = nil })}},
		{"canonical-only without canonical", nil, []handler.Module{bad(func(m *handler.Module) { m.Canonical = ""; m.CanonicalOnly = true })}},
		{"canonical reserved", nil, []handler.Module{bad(func(m *handler.Module) { m.Canonical = "objects" })}},
		{"canonical collides with a type dataset", []handler.Type{{Id: "t", Datasets: []handler.Dataset{{Name: "blocks_shared", DataVersion: "v", Handler: crdt.DefaultHandler{}}}}}, []handler.Module{good}},
		{"negative format version", nil, []handler.Module{bad(func(m *handler.Module) { m.FormatVersion = -1 })}},
		{"bad property", nil, []handler.Module{bad(func(m *handler.Module) {
			m.Properties = []handler.PropertyDecl{{Id: "_x", Kind: handler.PropertyKindString}}
		})}},
		{"derived property scope", nil, []handler.Module{bad(func(m *handler.Module) {
			m.Properties = []handler.PropertyDecl{{Id: "x", Kind: handler.PropertyKindString, Scope: handler.ScopeDerived}}
		})}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, ValidateExternalModules(tc.types, tc.mods))
		})
	}
}

func TestCatalog_DatasetVersionsOverridesBundleAndXKey(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "dsv.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	seedTypeObject(t, ctx, db, "spaceA", "fav-root")
	seedTypeObject(t, ctx, db, "spaceA", "other-root")
	seedDatasetDefs(t, ctx, db, "fav-root", "items", "s1")
	seedDatasetDefs(t, ctx, db, "other-root", "notes", "s2")

	objs, err := db.Collection(ctx, "spaceA_objects")
	require.NoError(t, err)
	_, err = objs.UpsertId(ctx, "fav-root", query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		tm := a.NewObject()
		tm.Set(typetype.FieldXKeyProp, a.NewString("favorites"))
		v.Set(typetype.TypeId, tm)
		return v, true, nil
	}))
	require.NoError(t, err)

	baseStore := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	bundleColl, err := db.Collection(ctx, baseStore.spaceIndexObjId+"_"+spaceindex.BundlesDataset)
	require.NoError(t, err)
	require.NoError(t, baseStore.Close())
	_, err = bundleColl.UpsertId(ctx, "favorites/v1", query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(spaceindex.FieldBundleRootId, a.NewString("fav-root"))
		roots := a.NewArray()
		roots.SetArrayItem(0, a.NewString("fav-root"))
		v.Set(spaceindex.FieldBundleRoots, roots)
		return v, true, nil
	}))
	require.NoError(t, err)

	favColl := types.CollectionName("fav-root", "items")
	otherColl := types.CollectionName("other-root", "notes")

	storeV1 := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	versV1, err := storeV1.handlerVersions()
	require.NoError(t, err)
	ctrlV1, err := storeV1.newController(ctx, "obj")
	require.NoError(t, err)
	require.NoError(t, storeV1.Close())

	metaColl, err := db.Collection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId: "fav-obj", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1,
		HandlerVersions: map[string]int{favColl: versV1[favColl]},
	}))
	require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
		ObjectId: "other-obj", SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1,
		HandlerVersions: map[string]int{otherColl: versV1[otherColl]},
	}))

	storeV2 := NewStore(StoreConfig{
		DB: db, SpaceId: "spaceA",
		DatasetVersions: map[string]int{"favorites/v1": 2},
	})
	t.Cleanup(func() { _ = storeV2.Close() })
	versV2, err := storeV2.handlerVersions()
	require.NoError(t, err)
	assert.NotEqual(t, versV1[favColl], versV2[favColl], "bundle id override bumps only favorites dataset")
	assert.Equal(t, versV1[otherColl], versV2[otherColl], "unrelated runtime dataset keeps its version")
	assert.False(t, storeV2.registrationCurrent(ctrlV1, favColl), "reads through a controller of the old version stop")
	assert.True(t, storeV2.registrationCurrent(ctrlV1, otherColl))
	ctrlV2, err := storeV2.newController(ctx, "obj")
	require.NoError(t, err)
	assert.True(t, storeV2.registrationCurrent(ctrlV2, favColl))

	stale, err := crdt.StaleObjects(ctx, metaColl, "spaceA", versV2)
	require.NoError(t, err)
	assert.Equal(t, []string{"fav-obj"}, stale, "only objects touching favorites/v1 rebuild")

	require.NoError(t, ValidateDatasetVersions(map[string]int{"favorites/v1": 2, "items": MaxDatasetVersion}))
	require.Error(t, ValidateDatasetVersions(map[string]int{"": 2}))
	require.Error(t, ValidateDatasetVersions(map[string]int{"favorites/v1": 0}))
	require.Error(t, ValidateDatasetVersions(map[string]int{"favorites/v1": MaxDatasetVersion + 1}))
}

func TestCatalog_DatasetVersionsPrecedenceAndCustomModuleShift(t *testing.T) {
	ds := types.CompiledDataset{
		Key: "items", Name: "fav-root_items", Module: "custom.mod", TypeId: "fav-root",
		Schema: schema.Dataset{Fields: []schema.Field{{Id: "f", Schema: schema.Leaf(schema.KindString)}}},
	}
	meta := typeVersionMeta{xkey: "favorites", bundleId: "favorites/v1"}

	check := func(overrides map[string]int) int {
		s := &Store{datasetVersions: overrides}
		return s.runtimeDatasetVersion(ds, meta)
	}
	assert.Equal(t, 6, check(map[string]int{
		"fav-root_items":     6,
		"favorites/v1:items": 5,
		"favorites/v1":       4,
		"favorites:items":    3,
		"favorites":          2,
		"items":              1,
	}))
	assert.Equal(t, 5, check(map[string]int{
		"favorites/v1:items": 5,
		"favorites/v1":       4,
		"favorites:items":    3,
		"favorites":          2,
		"items":              1,
	}))
	assert.Equal(t, 4, check(map[string]int{"favorites/v1": 4, "favorites:items": 3, "favorites": 2, "items": 1}))
	assert.Equal(t, 3, check(map[string]int{"favorites:items": 3, "favorites": 2, "items": 1}))
	assert.Equal(t, 2, check(map[string]int{"favorites": 2, "items": 1}))
	assert.Equal(t, 1, check(map[string]int{"items": 1}))

	buildCustom := func(modVer, dsOverride int) int {
		s := &Store{
			modules: map[string]handler.Module{
				"custom.mod": {
					Name:           "custom.mod",
					HandlerVersion: modVer,
					New:            func(handler.ModuleInstance) handler.Dataset { return handler.Dataset{} },
				},
			},
			datasetVersions: map[string]int{"favorites/v1": dsOverride},
		}
		reg, err := s.instanceRegWithMeta(ds, meta)
		require.NoError(t, err)
		return reg.Version
	}
	assert.NotEqual(t, buildCustom(16, 2), buildCustom(17, 2))
	assert.NotEqual(t, buildCustom(1, 2), buildCustom(257, 2), "decimal module slot avoids 8-bit wrap across 1..999")
	assert.NotEqual(t, buildCustom(16, 2), buildCustom(16, 3))

	require.NoError(t, ValidateExternalModules(nil, []handler.Module{{
		Name: "custom_ok", Canonical: "custom_ok", CanonicalOnly: true, DataVersion: "v1",
		HandlerVersion: MaxModuleHandlerVersion,
		New:            func(handler.ModuleInstance) handler.Dataset { return handler.Dataset{} },
	}}))
	require.Error(t, ValidateExternalModules(nil, []handler.Module{{
		Name: "custom_bad", Canonical: "custom_bad", CanonicalOnly: true, DataVersion: "v1",
		HandlerVersion: MaxModuleHandlerVersion + 1,
		New:            func(handler.ModuleInstance) handler.Dataset { return handler.Dataset{} },
	}}))
}
