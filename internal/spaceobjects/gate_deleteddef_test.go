package spaceobjects

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

const (
	defSpace  = "spaceA"
	liveType  = "task"
	liveProp  = "status"
	goneColl  = "coll-gone"
	collProp  = "pRating0001"
	memberObj = "obj-member"
	drainWait = 5 * time.Second
)

// collPropChange is the change declaring the collection's property; its
// id derives the collection's first shortId.
const collPropChange = "c-coll-prop"

// defFixture is a regular space with a registered type and scripted
// trees for a collection definition and an object filed under it.
type defFixture struct {
	t     *testing.T
	ctx   context.Context
	db    anystore.DB
	space *scriptSpace
	store *Store
}

func newDefFixture(t *testing.T) *defFixture {
	t.Helper()
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "defs.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	f := &defFixture{t: t, ctx: ctx, db: db, space: newScriptSpace()}
	f.scriptCollection()
	f.open()
	return f
}

// open (re)opens the space's store on the fixture's database.
func (f *defFixture) open() {
	f.t.Helper()
	if f.store != nil {
		require.NoError(f.t, f.store.Close())
	}
	task := handler.Type{Id: liveType, Name: "Task", Properties: []handler.PropertyDecl{
		{Id: liveProp, Name: "Status", Kind: handler.PropertyKindString},
	}}
	f.store = NewStore(StoreConfig{DB: f.db, SpaceId: defSpace, ExtTypes: []handler.Type{task}})
	f.space.serve(f.t, f.store)
}

// scriptCollection writes the collection's tree: its objects row and
// one property definition.
func (f *defFixture) scriptCollection() {
	a := &anyenc.Arena{}
	row := a.NewObject()
	row.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(collectiontype.MetaMarker))
	row.Set(anytype.TypeId+".name", a.NewString("Reading list"))
	prop := a.NewObject()
	prop.Set(typetype.FieldKey, a.NewString("rating"))
	prop.Set(typetype.FieldKind, a.NewString("string"))
	prop.Set(typetype.FieldName, a.NewString("Rating"))
	tree := f.space.tree(goneColl)
	tree.add(f.t, crdt.Change{ChangeId: "c-coll-row", Dataset: properties.Dataset, DataVersion: properties.HandlerVersion,
		Records: []crdt.RecordChange{{Id: goneColl, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: row}}}}})
	tree.add(f.t, crdt.Change{ChangeId: collPropChange, Dataset: typetype.DatasetPropertyDefs, DataVersion: typetype.HandlerVersion,
		Records: []crdt.RecordChange{{Id: collProp, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: prop}}}}})
}

// memberChange is the shape of the parked changes seen on a real
// store: an objects-row upsert stamped with one pair naming the
// collection, setting a live type, the collections, a name and a
// property of the live type. extra keys are added to the last op.
func memberChange(shortId string, extra map[string]string) crdt.Change {
	a := &anyenc.Arena{}
	membership := a.NewObject()
	membership.Set(anytype.TypeId+"."+anytype.FieldType, a.NewString(liveType))
	colls := a.NewArray()
	colls.SetArrayItem(0, a.NewString(goneColl))
	membership.Set(anytype.TypeId+"."+anytype.FieldCollections, colls)
	name := a.NewObject()
	name.Set(anytype.TypeId+".name", a.NewString("Buy milk"))
	values := a.NewObject()
	values.Set(liveType+"."+liveProp, a.NewString("open"))
	for k, v := range extra {
		values.Set(k, a.NewString(v))
	}
	return crdt.Change{
		ChangeId: "c-member-create", Dataset: properties.Dataset,
		DataVersion: types.EncodeDataVersion([]types.DataVersionPair{{TypeId: goneColl, ShortId: shortId}}),
		Records: []crdt.RecordChange{{Id: memberObj, Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Payload: membership},
			{Type: crdt.OpSet, Payload: name},
			{Type: crdt.OpSet, Payload: values},
		}}},
	}
}

// materializeCollection loads the collection, landing its definition.
func (f *defFixture) materializeCollection() {
	f.t.Helper()
	_, err := f.store.Get(f.ctx, goneColl)
	require.NoError(f.t, err)
	known, err := f.store.reg.KnownShortId(f.ctx, goneColl, crdt.DeriveRecordId(collPropChange))
	require.NoError(f.t, err)
	require.True(f.t, known)
}

// deleteCollection deletes the collection the way any-sync's deletion
// loop reports a deleted tree. The purge leaves the deletion mark on
// the collection's `_meta` row; head storage is not modelled here.
func (f *defFixture) deleteCollection() {
	f.t.Helper()
	f.space.markDeleted(goneColl)
	require.NoError(f.t, f.store.MarkTreeDeleted(f.ctx, goneColl))
	known, err := f.store.reg.KnownShortId(f.ctx, goneColl, crdt.DeriveRecordId(collPropChange))
	require.NoError(f.t, err)
	require.False(f.t, known, "the purge drops the definition's collections")
	require.True(f.t, f.collectionDeletedHere())
}

// collectionDeletedHere reports whether the collection carries the
// purge's deletion mark.
func (f *defFixture) collectionDeletedHere() bool {
	f.t.Helper()
	meta, err := f.store.metaCollection(f.ctx)
	require.NoError(f.t, err)
	_, deleted, err := crdt.MetaStatus(f.ctx, meta, goneColl, defSpace)
	require.NoError(f.t, err)
	return deleted
}

// loadMember loads the member object, replaying its tree through the gate.
func (f *defFixture) loadMember() *object.Object {
	f.t.Helper()
	obj, err := f.store.Get(f.ctx, memberObj)
	require.NoError(f.t, err)
	return obj
}

// parked lists the parked changes as "changeId pending=[...]".
func (f *defFixture) parked() []string {
	f.t.Helper()
	var out []string
	for _, row := range countDetached(f.t, f.ctx, f.store) {
		out = append(out, fmt.Sprintf("%s pending=%v", row.ChangeId, row.Pending))
	}
	return out
}

// memberRow reads the member's objects row; nil when absent.
func (f *defFixture) memberRow() *anyenc.Value {
	f.t.Helper()
	coll, err := f.store.SharedObjects(f.ctx)
	require.NoError(f.t, err)
	doc, err := coll.FindId(f.ctx, memberObj)
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil
	}
	require.NoError(f.t, err)
	return anyenc.MustParse(doc.Value().MarshalTo(nil))
}

// eventuallyApplied waits for the member's change to leave _detached
// and land on its row.
func (f *defFixture) eventuallyApplied() {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		return len(f.parked()) == 0 && f.memberRow() != nil
	}, drainWait, 10*time.Millisecond, "parked: %v; row: %v", f.parked(), f.memberRow())
}

// A change naming a definition already deleted when it arrives applies.
func TestGateDeletedDefinition_AppliesWhenDeletedAtArrival(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	f.deleteCollection()
	f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId(collPropChange), nil))

	f.loadMember()

	assert.Empty(t, f.parked())
	require.NotNil(t, f.memberRow())
}

// A change parked on a definition not known yet applies once the
// definition is deleted: the purge wakes the drainer.
func TestGateDeletedDefinition_ParkedRowDrainsWhenDefinitionPurged(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	// A later definition change of the collection this device never got.
	f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId("c-coll-prop-later"), nil))
	f.loadMember()
	require.Len(t, f.parked(), 1)

	f.deleteCollection()

	f.eventuallyApplied()
}

// A row parked by an earlier run on a definition deleted since drains
// on the drain kick that follows the store's start.
func TestGateDeletedDefinition_ParkedRowDrainsOnStartKick(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	f.deleteCollection()
	ch := memberChange(crdt.DeriveRecordId(collPropChange), nil)
	tree := f.space.tree(memberObj)
	tree.add(t, ch)
	// The row an earlier SDK parked, as its gate wrote it.
	stored := tree.stored(0)
	require.NoError(t, f.store.Park(f.ctx, DetachedRow{
		ChangeId: stored.Id, SpaceId: defSpace, ObjectId: memberObj, AddSeq: stored.AddSeq, OrderId: stored.OrderId,
		Timestamp: stored.Timestamp, Payload: stored.Data, Dataset: properties.Dataset,
		Pending: []types.DataVersionPair{{TypeId: goneColl, ShortId: crdt.DeriveRecordId(collPropChange)}},
	}))

	f.open()
	// The space service kicks the drainer once a store is built.
	f.store.NotifyDrainer(types.DataVersionPair{})

	f.eventuallyApplied()
}

// A change naming several definitions of a deleted collection waits on
// none of them: it applies at arrival, and a parked one drains with the
// purge.
func TestGateDeletedDefinition_EveryPairOfADeletedOwnerIsSatisfied(t *testing.T) {
	several := func() crdt.Change {
		ch := memberChange("", nil)
		ch.DataVersion = types.EncodeDataVersion([]types.DataVersionPair{
			{TypeId: goneColl, ShortId: crdt.DeriveRecordId(collPropChange)},
			{TypeId: goneColl, ShortId: crdt.DeriveRecordId("c-coll-prop-later")},
			{TypeId: goneColl, ShortId: crdt.DeriveRecordId("c-coll-prop-last")},
		})
		return ch
	}

	t.Run("deleted at arrival", func(t *testing.T) {
		f := newDefFixture(t)
		f.materializeCollection()
		f.deleteCollection()
		f.space.tree(memberObj).add(t, several())

		f.loadMember()

		assert.Empty(t, f.parked())
		require.NotNil(t, f.memberRow())
	})

	t.Run("deleted while parked", func(t *testing.T) {
		f := newDefFixture(t)
		f.materializeCollection()
		f.space.tree(memberObj).add(t, several())
		f.loadMember()
		rows := countDetached(t, f.ctx, f.store)
		require.Len(t, rows, 1)
		assert.Equal(t, []types.DataVersionPair{
			{TypeId: goneColl, ShortId: crdt.DeriveRecordId("c-coll-prop-last")},
			{TypeId: goneColl, ShortId: crdt.DeriveRecordId("c-coll-prop-later")},
		}, sortedPairs(rows[0].Pending), "the known definition is not waited on")

		f.deleteCollection()

		f.eventuallyApplied()
	})
}

func sortedPairs(pairs []types.DataVersionPair) []types.DataVersionPair {
	out := slices.Clone(pairs)
	slices.SortFunc(out, func(a, b types.DataVersionPair) int {
		return cmp.Or(strings.Compare(a.TypeId, b.TypeId), strings.Compare(a.ShortId, b.ShortId))
	})
	return out
}

// The applied change keeps the type, the collections, the name and the
// live type's property.
func TestGateDeletedDefinition_AppliedRowKeepsItsValues(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	f.deleteCollection()
	f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId(collPropChange), nil))

	f.loadMember()

	row := f.memberRow()
	require.NotNil(t, row, "parked: %v", f.parked())
	assert.Equal(t, liveType, row.GetString(anytype.TypeId, anytype.FieldType))
	assert.Equal(t, []string{goneColl}, stringsOf(row.Get(anytype.TypeId), anytype.FieldCollections))
	assert.Equal(t, "Buy milk", row.GetString(anytype.TypeId, "name"))
	assert.Equal(t, "open", row.GetString(liveType, liveProp))
}

// A change applied past the gate after its definition's deletion keeps
// every key but the one under the deleted definition's namespace.
func TestGateDeletedDefinition_ApplyShedsTheDeletedNamespace(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	f.deleteCollection()
	f.space.tree(memberObj)
	obj := f.loadMember()
	ch := memberChange(crdt.DeriveRecordId(collPropChange), map[string]string{goneColl + "." + collProp: "5"})
	ch.SpaceId, ch.ObjectId, ch.VersionId, ch.Timestamp = defSpace, memberObj, crdt.VersionId(scriptOrderIds.Next("")), 1000

	require.NoError(t, obj.ApplyDecoded(f.ctx, ch))

	row := f.memberRow()
	require.NotNil(t, row)
	assert.Equal(t, liveType, row.GetString(anytype.TypeId, anytype.FieldType))
	assert.Equal(t, []string{goneColl}, stringsOf(row.Get(anytype.TypeId), anytype.FieldCollections))
	assert.Equal(t, "Buy milk", row.GetString(anytype.TypeId, "name"))
	assert.Equal(t, "open", row.GetString(liveType, liveProp))
	assert.Nil(t, row.Get(goneColl), "no value under the deleted definition: %s", row)
}

// A change naming a definition not known yet parks, and applies once
// the definition arrives.
func TestGateDeletedDefinition_UnknownDefinitionParksUntilItArrives(t *testing.T) {
	f := newDefFixture(t)
	f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId(collPropChange), nil))

	f.loadMember()
	require.Len(t, f.parked(), 1)
	require.Nil(t, f.memberRow())
	require.False(t, f.collectionDeletedHere())

	f.materializeCollection()

	f.eventuallyApplied()
	assert.Equal(t, liveType, f.memberRow().GetString(anytype.TypeId, anytype.FieldType))
}

// The parked rows of a deleted object go with it, and a later drain
// does not bring the object back.
func TestGateDeletedDefinition_DeletedObjectTakesItsParkedRows(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	a := &anyenc.Arena{}
	name := a.NewObject()
	name.Set(anytype.TypeId+".name", a.NewString("Draft"))
	tree := f.space.tree(memberObj)
	tree.add(t, crdt.Change{ChangeId: "c-member-name", Dataset: properties.Dataset, DataVersion: properties.HandlerVersion,
		Records: []crdt.RecordChange{{Id: memberObj, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: name}}}}})
	later := memberChange(crdt.DeriveRecordId("c-coll-prop-later"), nil)
	later.ChangeId = "c-member-later"
	later.Records[0].Upsert = false
	tree.add(t, later)
	f.loadMember()
	require.Len(t, f.parked(), 1)
	require.NotNil(t, f.memberRow())

	f.space.markDeleted(memberObj)
	require.NoError(t, f.store.MarkTreeDeleted(f.ctx, memberObj))
	assert.Empty(t, f.parked())
	assert.Nil(t, f.memberRow())

	f.deleteCollection()
	require.NoError(t, f.store.Drain(f.ctx))
	assert.Empty(t, f.parked())
	assert.Nil(t, f.memberRow(), "the deleted object stays deleted")
}

// laterPairs names definitions of the collection that this device never
// held, after the one it did.
func laterPairs() []types.DataVersionPair {
	return []types.DataVersionPair{
		{TypeId: goneColl, ShortId: crdt.DeriveRecordId(collPropChange)},
		{TypeId: goneColl, ShortId: "short-later"},
		{TypeId: goneColl, ShortId: "short-last"},
	}
}

func TestGateDeletedDefinition_UnregisteredDatasetOfDeletedTypeUnparksOnDrain(t *testing.T) {
	for name, pending := range map[string][]types.DataVersionPair{
		"one definition":      laterPairs()[1:2],
		"several definitions": laterPairs()[1:],
	} {
		t.Run(name, func(t *testing.T) {
			f := newDefFixture(t)
			f.materializeCollection()
			require.NoError(t, f.store.Park(f.ctx, DetachedRow{
				ChangeId:  "c-dead-runtime",
				SpaceId:   defSpace,
				ObjectId:  memberObj,
				Dataset:   types.CollectionName(goneColl, "notes"),
				AddSeq:    1,
				OrderId:   "0001",
				Timestamp: 100,
				Payload:   []byte("opaque"),
				Pending:   pending,
			}))
			require.Len(t, f.parked(), 1)

			f.deleteCollection()
			require.NoError(t, f.store.Drain(f.ctx))
			assert.Empty(t, f.parked(), "unregistered runtime dataset of a deleted definition must unpark on Drain")
		})
	}
}

func TestGateDeletedDefinition_UnregisteredDatasetOfDeletedTypeSkipsOnReplay(t *testing.T) {
	for name, pairs := range map[string][]types.DataVersionPair{
		"one definition":      laterPairs()[:1],
		"several definitions": laterPairs(),
	} {
		t.Run(name, func(t *testing.T) {
			f := newDefFixture(t)
			f.materializeCollection()
			f.deleteCollection()

			a := &anyenc.Arena{}
			f.space.tree(memberObj).add(t, crdt.Change{
				ChangeId:    "c-dead-runtime-replay",
				Dataset:     types.CollectionName(goneColl, "notes"),
				DataVersion: types.EncodeDataVersion(pairs),
				Records: []crdt.RecordChange{{
					Id: "rec-1", Upsert: true,
					Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"title"}, Payload: a.NewString("stale")}},
				}},
			})
			f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId(collPropChange), nil))

			f.loadMember()
			assert.Empty(t, f.parked(), "deleted owner runtime dataset skips cleanly without parking or wedging replay")
			require.NotNil(t, f.memberRow())
		})
	}
}

// A change naming definitions of a deleted collection and one of a live
// owner this device lacks waits on the live one only.
func TestGateDeletedDefinition_LiveOwnerStillGatesNextToADeletedOne(t *testing.T) {
	const liveColl = "coll-live"
	live := types.DataVersionPair{TypeId: liveColl, ShortId: "short-live"}
	mixed := func() crdt.Change {
		ch := memberChange("", nil)
		ch.DataVersion = types.EncodeDataVersion(append(laterPairs(), live))
		return ch
	}
	lands := func(t *testing.T, f *defFixture) {
		t.Helper()
		landShortId(t, f.ctx, f.store, liveColl, live.ShortId)
		require.NoError(t, f.store.Drain(f.ctx))
		f.eventuallyApplied()
	}

	t.Run("deleted at arrival", func(t *testing.T) {
		f := newDefFixture(t)
		f.materializeCollection()
		f.deleteCollection()
		f.space.tree(memberObj).add(t, mixed())

		f.loadMember()

		rows := countDetached(t, f.ctx, f.store)
		require.Len(t, rows, 1)
		assert.Equal(t, []types.DataVersionPair{live}, rows[0].Pending)
		assert.Nil(t, f.memberRow())
		lands(t, f)
	})

	t.Run("deleted while parked", func(t *testing.T) {
		f := newDefFixture(t)
		f.materializeCollection()
		f.space.tree(memberObj).add(t, mixed())
		f.loadMember()
		require.Len(t, f.parked(), 1)

		f.deleteCollection()
		require.NoError(t, f.store.Drain(f.ctx))

		require.Len(t, f.parked(), 1, "the live owner's definition is still missing")
		assert.Nil(t, f.memberRow())
		lands(t, f)
	})
}

// A change of a chunk that will park has the parked-changes collection
// opened before the chunk's transaction, also when its dataset belongs
// to a deleted definition and it waits on a live one.
func TestGate_WarmOpensParkedChangesNextToADeletedOwner(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	f.deleteCollection()
	f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId(collPropChange), nil))
	ctrl := f.loadMember().Controller()
	// The purge opened the collection: forgotten here, so that only the
	// warm-up opens it.
	f.store.mu.Lock()
	f.store.detached = nil
	f.store.mu.Unlock()
	opened := func() bool {
		f.store.mu.Lock()
		defer f.store.mu.Unlock()
		return f.store.detached != nil
	}
	ch := &crdt.Change{
		ChangeId: "c-mixed", Dataset: types.CollectionName(goneColl, "notes"),
		DataVersion: types.EncodeDataVersion(append(laterPairs(), types.DataVersionPair{TypeId: "coll-live", ShortId: "short-live"})),
	}

	f.store.warmGateFor(ctrl)(f.ctx, ch)

	assert.True(t, opened())
	verdict, err := f.store.gateFor(memberObj, ctrl)(f.ctx, ch, []byte("raw"))
	require.NoError(t, err)
	assert.True(t, verdict.Park)
}

// A replay of a single change is not warmed: it opens the parked-changes
// collection inside its transaction, removes the row an earlier run
// parked for the change, and leaves the store a handle that still parks.
func TestGate_SingleChangeReplayClearsItsParkedRow(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	tree := f.space.tree(memberObj)
	tree.add(t, memberChange(crdt.DeriveRecordId(collPropChange), nil))
	stored := tree.stored(0)
	row := DetachedRow{
		ChangeId: stored.Id, SpaceId: defSpace, ObjectId: memberObj, AddSeq: stored.AddSeq, OrderId: stored.OrderId,
		Timestamp: stored.Timestamp, Payload: stored.Data, Dataset: properties.Dataset,
		Pending: []types.DataVersionPair{{TypeId: goneColl, ShortId: crdt.DeriveRecordId(collPropChange)}},
	}
	require.NoError(t, f.store.Park(f.ctx, row))
	f.open()

	f.loadMember()

	assert.Empty(t, f.parked())
	require.NotNil(t, f.memberRow())
	row.ChangeId = "c-member-later"
	require.NoError(t, f.store.Park(f.ctx, row))
	assert.Len(t, f.parked(), 1)
}

// writeTxHookDB runs a hook before the next write transaction opens.
type writeTxHookDB struct {
	anystore.DB
	next atomic.Pointer[func()]
}

func (d *writeTxHookDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	if h := d.next.Swap(nil); h != nil {
		(*h)()
	}
	return d.DB.WriteTx(ctx)
}

// A rebuild wipes a definition after a replay chunk was warmed and
// before the chunk's transaction opens. The chunk's change that names
// the definition parks, and applies with its value once the definition
// is rebuilt.
func TestGate_DefinitionWipedBeforeTheChunkParks(t *testing.T) {
	f := newDefFixture(t)
	db := &writeTxHookDB{DB: f.db}
	f.db = db
	f.open()
	f.materializeCollection()

	member := f.space.tree(memberObj)
	member.add(t, memberChange(crdt.DeriveRecordId(collPropChange), map[string]string{goneColl + "." + collProp: "five"}))
	a := &anyenc.Arena{}
	name := a.NewObject()
	name.Set(anytype.TypeId+".name", a.NewString("Buy bread"))
	member.add(t, crdt.Change{ChangeId: "c-member-rename", Dataset: properties.Dataset, Records: []crdt.RecordChange{
		{Id: memberObj, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: name}}},
	}})
	// Opened here, so that the next write transaction is the chunk's.
	_, err := f.store.SharedObjects(f.ctx)
	require.NoError(t, err)

	wiped := func() bool {
		for _, dataset := range []string{"_properties", "_shortIds"} {
			if _, err := db.DB.OpenCollection(f.ctx, goneColl+dataset); err == nil {
				return false
			}
		}
		return true
	}
	// The rebuild wipes the definition, then waits here to replay it.
	definition := f.space.tree(goneColl)
	definition.changesMu.Lock()
	rebuilt := make(chan error, 1)
	var started, wipedInTime atomic.Bool
	rebuild := func() {
		started.Store(true)
		go func() { rebuilt <- f.store.Reindex(f.ctx, goneColl) }()
		for deadline := time.Now().Add(drainWait); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			if wiped() {
				wipedInTime.Store(true)
				return
			}
		}
	}
	db.next.Store(&rebuild)
	// Lets the rebuild through and waits for it, on a failed check too.
	finish := sync.OnceValue(func() error {
		definition.changesMu.Unlock()
		if !started.Load() {
			return errors.New("the chunk opened no write transaction")
		}
		select {
		case err := <-rebuilt:
			return err
		case <-time.After(drainWait):
			return errors.New("the rebuild did not finish")
		}
	})
	defer finish()

	f.loadMember()

	require.True(t, wipedInTime.Load(), "the rebuild did not wipe the definition before the chunk")
	parked := countDetached(t, f.ctx, f.store)
	require.NoError(t, finish())
	require.NotEmpty(t, parked)
	assert.Equal(t, "c-member-create", parked[0].ChangeId)
	f.eventuallyApplied()
	assert.Equal(t, "five", f.memberRow().GetString(goneColl, collProp))
}
