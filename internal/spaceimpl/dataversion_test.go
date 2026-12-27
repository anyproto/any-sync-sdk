package spaceimpl

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	"github.com/anyproto/any-sync-sdk/space"
)

// maxRaceRounds bounds a race between two concurrent definitions,
// repeated until a chosen one is the writer's latest: which of them
// that is depends on their change ids, an even chance each round.
const maxRaceRounds = 64

// neverLatest is the failure of a race no round of which went the
// chosen way.
const neverLatest = "the other device's definition was never the writer's latest"

// dvDevice is one device of an account, offline: its own storage and
// store over the account's derived space. Trees move between devices
// only through pull.
type dvDevice struct {
	t   *testing.T
	ctx context.Context
	app *anysyncx.App
	db  anystore.DB
	sp  *spaceImpl
}

func newDvDevice(t *testing.T, name string) *dvDevice {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	off := false
	app, err := anysyncx.New(ctx, config.Config{
		Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(wtOfflineNodeConf)},
		P2P:     config.P2P{Enabled: &off},
	}, wtKeys{account: wtKey("account"), device: wtKey("device/" + name)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Close(context.Background()) })
	signKey := app.AccountKeys().SignKey
	payload := spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        "wt.space",
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
	spaceId, err := app.SpaceService().DeriveId(ctx, payload)
	require.NoError(t, err)
	app.MarkSpaceLocalOnly(spaceId)
	_, err = app.SpaceService().DeriveSpace(ctx, payload)
	require.NoError(t, err)
	db, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space:   loadedSpace(t, app, spaceId),
		DB:      db,
		SignKey: signKey,
		SpaceId: spaceId,
		Alloc:   object.NewVersionAllocator(""),
	})
	require.NoError(t, store.EnsureApplySeq(ctx))
	t.Cleanup(func() { _ = store.Close() })
	return &dvDevice{t: t, ctx: ctx, app: app, db: db, sp: newSpace(spaceId, app, nil, store, nil)}
}

func dvDevices(t *testing.T, names ...string) []*dvDevice {
	t.Helper()
	out := make([]*dvDevice, len(names))
	for i, name := range names {
		out[i] = newDvDevice(t, name)
	}
	return out
}

func (d *dvDevice) treePayload(id string) treestorage.TreeStorageCreatePayload {
	d.t.Helper()
	ts, err := loadedSpace(d.t, d.app, d.sp.id).Storage().TreeStorage(d.ctx, id)
	require.NoError(d.t, err)
	root, err := ts.Root(d.ctx)
	require.NoError(d.t, err)
	heads, err := ts.Heads(d.ctx)
	require.NoError(d.t, err)
	p := treestorage.TreeStorageCreatePayload{
		RootRawChange: &treechangeproto.RawTreeChangeWithId{RawChange: slices.Clone(root.RawChange), Id: root.Id},
		Heads:         slices.Clone(heads),
	}
	require.NoError(d.t, ts.GetAfterOrder(d.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		if sc.Id != root.Id {
			p.Changes = append(p.Changes, &treechangeproto.RawTreeChangeWithId{RawChange: slices.Clone(sc.RawChange), Id: sc.Id})
		}
		return true, nil
	}))
	return p
}

// pull gives d every change of the object's tree that from holds.
func (d *dvDevice) pull(from *dvDevice, id string) {
	d.t.Helper()
	p := from.treePayload(id)
	obj, err := d.sp.store.PutTreeFromPayload(d.ctx, p)
	require.NoError(d.t, err)
	tree := obj.Tree()
	tree.Lock()
	defer tree.Unlock()
	_, err = tree.AddRawChanges(d.ctx, objecttree.RawChangesPayload{NewHeads: p.Heads, RawChanges: p.Changes})
	require.NoError(d.t, err)
}

// storeOnly puts every change of the object's tree that from holds into
// d's tree storage, through a tree of its own: no object of d applies
// them until its next load.
func (d *dvDevice) storeOnly(from *dvDevice, id string) {
	d.t.Helper()
	p := from.treePayload(id)
	cs := loadedSpace(d.t, d.app, d.sp.id)
	ts, err := cs.Storage().TreeStorage(d.ctx, id)
	require.NoError(d.t, err)
	tree, err := objecttree.BuildObjectTree(ts, cs.Acl())
	require.NoError(d.t, err)
	tree.Lock()
	defer tree.Unlock()
	_, err = tree.AddRawChanges(d.ctx, objecttree.RawChangesPayload{NewHeads: p.Heads, RawChanges: p.Changes})
	require.NoError(d.t, err)
}

// lastDataVersion returns the pairs the newest change of the object's
// tree carries.
func (d *dvDevice) lastDataVersion(id string) []types.DataVersionPair {
	d.t.Helper()
	cs := loadedSpace(d.t, d.app, d.sp.id)
	ts, err := cs.Storage().TreeStorage(d.ctx, id)
	require.NoError(d.t, err)
	tree, err := objecttree.BuildObjectTree(ts, cs.Acl())
	require.NoError(d.t, err)
	codec := object.NewCodec()
	last := ""
	tree.Lock()
	defer tree.Unlock()
	require.NoError(d.t, tree.IterateRoot(func(ch *objecttree.Change, decrypted []byte) (any, error) {
		if ch.Id == tree.Id() {
			return nil, nil
		}
		decoded, err := codec.Decode(decrypted)
		if err != nil {
			return nil, err
		}
		return decoded.DataVersion, nil
	}, func(ch *objecttree.Change) bool {
		if dv, ok := ch.Model.(string); ok {
			last = dv
		}
		return true
	}))
	pairs, err := types.ParseDataVersion(last)
	require.NoError(d.t, err)
	return pairs
}

func (d *dvDevice) heads(id string) []string {
	d.t.Helper()
	obj, err := d.sp.store.Get(d.ctx, id)
	require.NoError(d.t, err)
	return obj.Tree().Heads()
}

// prop reads a string property value off the object's row.
func (d *dvDevice) prop(objectId, ownerId, propId string) string {
	d.t.Helper()
	row, err := d.sp.Objects().Get(d.ctx, objectId)
	require.NoError(d.t, err)
	return row.GetString(ownerId, propId)
}

// record reads the named string fields of one dataset record; nil when
// the record is absent.
func (d *dvDevice) record(objectId, dataset, recordId string, fields ...string) []string {
	d.t.Helper()
	obj, err := d.sp.store.Get(d.ctx, objectId)
	require.NoError(d.t, err)
	rec := obj.Controller().Get(d.ctx, dataset, recordId)
	if rec == nil || rec.Get(crdt.DeletedAtField) != nil {
		return nil
	}
	out := make([]string, len(fields))
	for i, f := range fields {
		out[i] = rec.GetString(f)
	}
	return out
}

// recordJSON is record for fields of any kind: each value as JSON, ""
// for a field the record lacks.
func (d *dvDevice) recordJSON(objectId, dataset, recordId string, fields ...string) []string {
	d.t.Helper()
	obj, err := d.sp.store.Get(d.ctx, objectId)
	require.NoError(d.t, err)
	rec := obj.Controller().Get(d.ctx, dataset, recordId)
	if rec == nil || rec.Get(crdt.DeletedAtField) != nil {
		return nil
	}
	out := make([]string, len(fields))
	for i, f := range fields {
		if v := rec.Get(f); v != nil {
			out[i] = v.String()
		}
	}
	return out
}

// settle drains d's parked changes and checks that d and from hold the
// same heads of every listed tree.
func (d *dvDevice) settle(from *dvDevice, ids ...string) {
	d.t.Helper()
	require.NoError(d.t, d.sp.store.Drain(d.ctx))
	for _, id := range ids {
		require.ElementsMatch(d.t, from.heads(id), d.heads(id), "heads of %s", id)
	}
}

// pairsOf parses the DataVersion DataVersionForChange resolves for ch.
func (d *dvDevice) pairsOf(ch crdt.Change, extraOwners ...string) []types.DataVersionPair {
	d.t.Helper()
	dv, err := d.sp.store.DataVersionForChange(d.ctx, &ch, extraOwners...)
	require.NoError(d.t, err)
	pairs, err := types.ParseDataVersion(dv)
	require.NoError(d.t, err)
	return pairs
}

func (d *dvDevice) latestShortId(ownerId string) string {
	d.t.Helper()
	id, err := d.sp.store.Registry().LatestShortId(d.ctx, ownerId)
	require.NoError(d.t, err)
	return id
}

// parkedRows lists the changes of the object this device holds back, in
// arrival order.
func (d *dvDevice) parkedRows(objectId string) []spaceobjects.DetachedRow {
	d.t.Helper()
	var rows []spaceobjects.DetachedRow
	require.NoError(d.t, d.sp.store.IterDetached(d.ctx, func(r spaceobjects.DetachedRow) bool {
		if r.ObjectId == objectId {
			rows = append(rows, r)
		}
		return true
	}))
	slices.SortFunc(rows, func(a, b spaceobjects.DetachedRow) int {
		return cmp.Or(cmp.Compare(a.AddSeq, b.AddSeq), strings.Compare(a.OrderId, b.OrderId))
	})
	return rows
}

// lastParked gives d the object's tree and returns how many changes
// that name a definition d holds back, and the definitions the last of
// them names. A device that holds none of the definitions holds back
// every such change.
func (d *dvDevice) lastParked(from *dvDevice, objectId string) (named []types.DataVersionPair, parked int) {
	d.t.Helper()
	d.pull(from, objectId)
	for _, row := range d.parkedRows(objectId) {
		ch, err := object.NewCodec().Decode(row.Payload)
		require.NoError(d.t, err)
		pairs, err := types.ParseDataVersion(ch.DataVersion)
		require.NoError(d.t, err)
		if len(pairs) > 0 {
			named, parked = pairs, parked+1
		}
	}
	return named, parked
}

// headShortId is the shortId of the tree's only head: the one of the
// definition change just written.
func (d *dvDevice) headShortId(id string) string {
	d.t.Helper()
	heads := d.heads(id)
	require.Len(d.t, heads, 1)
	return crdt.DeriveRecordId(heads[0])
}

// scan visits every row of a collection.
func (d *dvDevice) scan(collection string, each func(v *anyenc.Value)) {
	d.t.Helper()
	coll, err := d.db.OpenCollection(d.ctx, collection)
	require.NoError(d.t, err)
	it, err := coll.Find(nil).Iter(d.ctx)
	require.NoError(d.t, err)
	defer func() { _ = it.Close() }()
	for it.Next() {
		doc, err := it.Doc()
		require.NoError(d.t, err)
		each(doc.Value())
	}
	require.NoError(d.t, it.Err())
}

// creators maps each live property of the owner to the shortId whose
// row carries the property record's creation version.
func (d *dvDevice) creators(ownerId string) map[string]string {
	d.t.Helper()
	byVersion := map[string]string{}
	d.scan(ownerId+"_shortIds", func(v *anyenc.Value) {
		ver := v.GetString("_ver", "id")
		require.NotEmpty(d.t, ver)
		require.NotContains(d.t, byVersion, ver, "one shortId per version")
		byVersion[ver] = v.GetString("id")
	})
	out := map[string]string{}
	d.scan(ownerId+"_properties", func(v *anyenc.Value) {
		if v.Get(crdt.DeletedAtField) == nil {
			out[v.GetString("id")] = byVersion[v.GetString("_ver", "id")]
		}
	})
	return out
}

// atWriteGate runs the n-th step when a write asks the write gate for
// the n-th time: after that write loaded its object, before it locks
// the tree. A nil step passes, and so do the writes a step makes.
func (d *dvDevice) atWriteGate(steps ...func()) {
	d.t.Helper()
	var asked atomic.Int32
	var inStep atomic.Bool
	d.sp.store.SetGlobalGate(func() error {
		if inStep.Load() {
			return nil
		}
		if n := int(asked.Add(1)) - 1; n < len(steps) && steps[n] != nil {
			inStep.Store(true)
			defer inStep.Store(false)
			steps[n]()
		}
		return nil
	})
	d.t.Cleanup(func() { d.sp.store.SetGlobalGate(nil) })
}

// pairsFor pairs the owner with each distinct shortId.
func pairsFor(ownerId string, shortIds ...string) []types.DataVersionPair {
	var out []types.DataVersionPair
	for i, id := range shortIds {
		if !slices.Contains(shortIds[:i], id) {
			out = append(out, types.DataVersionPair{TypeId: ownerId, ShortId: id})
		}
	}
	return out
}

func setOp(owner, prop string, value any) space.Op {
	return space.Op{Type: space.OpSet, Path: owner + "." + prop, Value: value}
}

func objectsBatch(objectId string, ops ...space.Op) space.ModifyBatch {
	return space.ModifyBatch{
		ObjectId: objectId,
		Dataset:  properties.Dataset,
		Records:  []space.RecordModify{{Id: objectId, Upsert: true, Ops: ops}},
	}
}

// logType creates a type with one records dataset, `log`, declaring
// fields, and returns the type, the dataset's collection and its head.
func logType(t *testing.T, d *dvDevice, fields ...space.DatasetFieldDraft) (typeId, dataset, headId string) {
	t.Helper()
	return logTypeOf(t, d, space.DatasetDraft{Fields: fields})
}

// logTypeOf is logType for a draft: its key and id rule are set here.
func logTypeOf(t *testing.T, d *dvDevice, draft space.DatasetDraft) (typeId, dataset, headId string) {
	t.Helper()
	typeId, err := d.sp.Types().Create(d.ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	draft.Key, draft.IdRule = "log", space.IdUser
	_, err = d.sp.Types().AddPart(d.ctx, typeId, space.PartDraft{Key: "log", Datasets: []space.DatasetDraft{draft}})
	require.NoError(t, err)
	defs, err := d.sp.Types().Datasets(d.ctx, typeId)
	require.NoError(t, err)
	require.Len(t, defs, 1)
	return typeId, defs[0].Collection, defs[0].Id
}

// Two devices add a property to one type while apart. A third holds one
// of the definitions when it receives values written with both: every
// value lands once the other definition arrives. The race repeats
// until the definition the third device holds is the writer's latest.
func TestDataVersion_ConcurrentPropertiesGateTheirValues(t *testing.T) {
	for _, tc := range []struct {
		name       string
		concurrent bool
	}{
		{"concurrent definitions", true},
		{"sequential definitions", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			devs := dvDevices(t, "a", "b", "c")
			a, b, c := devs[0], devs[1], devs[2]
			ctx := a.ctx
			for range maxRaceRounds {
				typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
				require.NoError(t, err)
				b.pull(a, typ)
				c.pull(a, typ)
				plain, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
				require.NoError(t, err)
				viaModify, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
				require.NoError(t, err)

				one, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "One", Kind: space.PropertyKindString})
				require.NoError(t, err)
				if !tc.concurrent {
					c.pull(a, typ)
				}
				two, err := c.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Two", Kind: space.PropertyKindString})
				require.NoError(t, err)
				byC := c.headShortId(typ)
				if tc.concurrent {
					b.pull(c, typ) // B holds Two, not One.
				}
				a.pull(c, typ) // A holds both.
				otherIsLatest := a.latestShortId(typ) == byC

				created, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{
					Type:              typ,
					InitialProperties: map[string]map[string]any{typ: {one: "one", two: "two"}},
				})
				require.NoError(t, err)
				_, err = a.sp.Properties().Set(ctx, plain, typ, map[string]any{one: "one"})
				require.NoError(t, err)
				res, err := a.sp.Modify(ctx, objectsBatch(viaModify, setOp(typ, one, "one")))
				require.NoError(t, err)
				require.Empty(t, res.Rejections)

				objs := []string{created, plain, viaModify}
				for _, id := range objs {
					b.pull(a, id)
				}
				b.pull(a, typ)
				b.settle(a, append(objs, typ)...)
				for _, id := range objs {
					require.Equal(t, "one", a.prop(id, typ, one))
					assert.Equal(t, "one", b.prop(id, typ, one), "object %s", id)
				}
				assert.Equal(t, "two", b.prop(created, typ, two))
				if otherIsLatest {
					return
				}
			}
			require.Fail(t, neverLatest)
		})
	}
}

// The same race on a runtime records dataset, through Modify and
// through Upsert: two devices each add a field while apart.
func TestDataVersion_ConcurrentDatasetFieldsGateTheirValues(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c")
	a, b, c := devs[0], devs[1], devs[2]
	ctx := a.ctx
	for range maxRaceRounds {
		typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
		b.pull(a, typ)
		c.pull(a, typ)
		obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)
		_, err = a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "one", Kind: space.PropertyKindString})
		require.NoError(t, err)
		_, err = c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "two", Kind: space.PropertyKindString})
		require.NoError(t, err)
		byC := c.headShortId(typ)
		b.pull(c, typ)
		a.pull(c, typ)
		otherIsLatest := a.latestShortId(typ) == byC

		res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
			Id: "r1", Upsert: true, Ops: []space.Op{
				{Type: space.OpSet, Path: "title", Value: "t"},
				{Type: space.OpSet, Path: "one", Value: "1"},
				{Type: space.OpSet, Path: "two", Value: "2"},
			},
		}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: obj, Dataset: ds, Records: []space.UpsertRecord{{
			Id: "r2", Fields: map[string]any{"title": "t", "one": "1"},
		}}})
		require.NoError(t, err)
		require.Empty(t, ures.Rejections)

		b.pull(a, obj)
		b.pull(a, typ)
		b.settle(a, obj, typ)
		for _, d := range []*dvDevice{a, b} {
			assert.Equal(t, []string{"t", "1", "2"}, d.record(obj, ds, "r1", "title", "one", "two"))
			assert.Equal(t, []string{"t", "1"}, d.record(obj, ds, "r2", "title", "one"))
		}
		if otherIsLatest {
			return
		}
	}
	require.Fail(t, neverLatest)
}

// A Modify on the objects row that files an object in a collection and
// sets a property of that collection reaches a device before the
// collection does: the change waits for the definition and lands whole.
func TestModifyObjects_ValueWaitsForItsDefinition(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx

	pageType, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Page"})
	require.NoError(t, err)
	outline, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Outline"})
	require.NoError(t, err)
	parentProp, err := a.sp.Collections().AddProperty(ctx, outline, space.PropertyDraft{Name: "Parent", Kind: space.PropertyKindString})
	require.NoError(t, err)
	noteProp, err := a.sp.Collections().AddProperty(ctx, outline, space.PropertyDraft{Name: "Note", Kind: space.PropertyKindString})
	require.NoError(t, err)

	single, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: pageType})
	require.NoError(t, err)
	res, err := a.sp.Modify(ctx, objectsBatch(single,
		space.Op{Type: space.OpAddToSet, Path: anytype.TypeId + "." + anytype.FieldDirectCollections, Value: outline},
		setOp(outline, parentProp, "root-page"),
	))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	multi, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: pageType})
	require.NoError(t, err)
	res, err = a.sp.Modify(ctx, objectsBatch(multi, space.Op{Type: space.OpSet, Value: map[string]any{
		anytype.TypeId + "." + anytype.FieldDirectCollections: []string{outline},
		outline + "." + noteProp:                              "pinned",
	}}))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	// The pages arrive before the collection.
	b.pull(a, pageType)
	b.pull(a, single)
	b.pull(a, multi)
	b.pull(a, outline)
	b.settle(a, pageType, outline, single, multi)

	require.Equal(t, "root-page", a.prop(single, outline, parentProp))
	require.Equal(t, "pinned", a.prop(multi, outline, noteProp))
	for id, want := range map[string][2]string{single: {parentProp, "root-page"}, multi: {noteProp, "pinned"}} {
		row, err := b.sp.Objects().Get(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, []string{outline}, stringSliceFromRow(row, anytype.TypeId, anytype.FieldDirectCollections))
		assert.Equal(t, want[1], row.GetString(outline, want[0]))
	}
}

// Array ops written through Modify and ModifyMany name the property
// they write: a device that holds the collection without that property
// keeps the elements once the definition arrives.
func TestModifyObjects_ArrayOpWaitsForItsDefinition(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx

	pageType, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Page"})
	require.NoError(t, err)
	outline, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Outline"})
	require.NoError(t, err)
	initial, err := a.sp.Collections().AddProperty(ctx, outline, space.PropertyDraft{Name: "Initial", Kind: space.PropertyKindString})
	require.NoError(t, err)
	page, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type:              pageType,
		Collections:       []string{outline},
		InitialProperties: map[string]map[string]any{outline: {initial: "v1"}},
	})
	require.NoError(t, err)
	b.pull(a, pageType)
	b.pull(a, outline)

	backlinks, err := a.sp.Collections().AddProperty(ctx, outline, space.PropertyDraft{Name: "Backlinks", Kind: space.PropertyKindArray})
	require.NoError(t, err)
	addBacklink := func(target string) space.ModifyBatch {
		return space.ModifyBatch{ObjectId: page, Dataset: properties.Dataset, Records: []space.RecordModify{{
			Id:  page,
			Ops: []space.Op{{Type: space.OpAddToSet, Path: outline + "." + backlinks, Value: target}},
		}}}
	}
	res, err := a.sp.Modify(ctx, addBacklink("target-1"))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	many, err := a.sp.ModifyMany(ctx, []space.ModifyBatch{addBacklink("target-2")})
	require.NoError(t, err)
	require.Len(t, many, 1)
	require.Empty(t, many[0].Rejections)

	// The page arrives before the collection's new property.
	b.pull(a, page)
	b.pull(a, outline)
	b.settle(a, pageType, outline, page)

	want := []string{"target-1", "target-2"}
	rowA, err := a.sp.Objects().Get(ctx, page)
	require.NoError(t, err)
	require.ElementsMatch(t, want, stringSliceFromRow(rowA, outline, backlinks))
	rowB, err := b.sp.Objects().Get(ctx, page)
	require.NoError(t, err)
	assert.Equal(t, "v1", rowB.GetString(outline, initial))
	assert.ElementsMatch(t, want, stringSliceFromRow(rowB, outline, backlinks))
}

// A change that names no definition is not held back: membership alone
// applies before the collection arrives, and a Modify whose definitions
// are already here applies at once.
func TestModifyObjects_AppliesWhenNothingIsMissing(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx

	pageType, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Page"})
	require.NoError(t, err)
	outline, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Outline"})
	require.NoError(t, err)
	parentProp, err := a.sp.Collections().AddProperty(ctx, outline, space.PropertyDraft{Name: "Parent", Kind: space.PropertyKindString})
	require.NoError(t, err)

	filed, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: pageType})
	require.NoError(t, err)
	res, err := a.sp.Modify(ctx, objectsBatch(filed,
		space.Op{Type: space.OpAddToSet, Path: anytype.TypeId + "." + anytype.FieldDirectCollections, Value: outline},
	))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	b.pull(a, pageType)
	b.pull(a, filed)
	row, err := b.sp.Objects().Get(ctx, filed)
	require.NoError(t, err)
	assert.Equal(t, []string{outline}, stringSliceFromRow(row, anytype.TypeId, anytype.FieldDirectCollections))

	b.pull(a, outline)
	valued, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: pageType})
	require.NoError(t, err)
	res, err = a.sp.Modify(ctx, objectsBatch(valued,
		space.Op{Type: space.OpAddToSet, Path: anytype.TypeId + "." + anytype.FieldDirectCollections, Value: outline},
		setOp(outline, parentProp, "root-page"),
	))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	b.pull(a, valued)
	assert.Equal(t, "root-page", b.prop(valued, outline, parentProp))
}

// An objects change names, per owner it writes under, the owner's
// latest definition and the one that created each property written. A
// bare create names the latest of the type and collections it files
// under; a change that writes no property value names nothing.
func TestDataVersion_ObjectsChangeNamesItsProperties(t *testing.T) {
	devs := dvDevices(t, "a", "probe")
	a, probe := devs[0], devs[1]
	ctx := a.ctx

	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	p1, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "One", Kind: space.PropertyKindString})
	require.NoError(t, err)
	s1 := a.headShortId(typ)
	p2, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Two", Kind: space.PropertyKindString})
	require.NoError(t, err)
	s2 := a.headShortId(typ)
	coll, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Outline"})
	require.NoError(t, err)
	c1, err := a.sp.Collections().AddProperty(ctx, coll, space.PropertyDraft{Name: "Parent", Kind: space.PropertyKindString})
	require.NoError(t, err)
	sc1 := a.headShortId(coll)
	_, err = a.sp.Collections().AddProperty(ctx, coll, space.PropertyDraft{Name: "Note", Kind: space.PropertyKindString})
	require.NoError(t, err)
	sc2 := a.headShortId(coll)
	require.Equal(t, s2, a.latestShortId(typ))
	require.Equal(t, sc2, a.latestShortId(coll))
	require.Equal(t, map[string]string{p1: s1, p2: s2}, a.creators(typ))

	bare, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ, Collections: []string{coll}})
	require.NoError(t, err)
	named, parked := probe.lastParked(a, bare)
	require.Equal(t, 1, parked)
	assert.ElementsMatch(t, append(pairsFor(typ, s2), pairsFor(coll, sc2)...), named, "a bare create")

	valued, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type: typ, InitialProperties: map[string]map[string]any{typ: {p1: "x"}},
	})
	require.NoError(t, err)
	named, parked = probe.lastParked(a, valued)
	require.Equal(t, 1, parked)
	assert.ElementsMatch(t, pairsFor(typ, s1, s2), named, "a create with a value")

	_, err = a.sp.Properties().Set(ctx, bare, coll, map[string]any{c1: "x"})
	require.NoError(t, err)
	named, parked = probe.lastParked(a, bare)
	require.Equal(t, 2, parked)
	assert.ElementsMatch(t, pairsFor(coll, sc1, sc2), named, "Properties().Set")

	res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: bare, Dataset: properties.Dataset, Records: []space.RecordModify{{
		Id: bare, Ops: []space.Op{
			setOp(typ, p1, "x"),
			{Type: space.OpSet, Value: map[string]any{coll + "." + c1: "y"}},
		},
	}}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	named, parked = probe.lastParked(a, bare)
	require.Equal(t, 3, parked)
	assert.ElementsMatch(t, append(pairsFor(typ, s1, s2), pairsFor(coll, sc1, sc2)...), named, "Modify")

	many, err := a.sp.ModifyMany(ctx, []space.ModifyBatch{objectsBatch(bare, setOp(typ, p2, "z"))})
	require.NoError(t, err)
	require.Len(t, many, 1)
	require.Empty(t, many[0].Rejections)
	named, parked = probe.lastParked(a, bare)
	require.Equal(t, 4, parked)
	assert.ElementsMatch(t, pairsFor(typ, s2), named, "ModifyMany")

	res, err = a.sp.Modify(ctx, objectsBatch(bare, setOp(anytype.TypeId, "name", "Renamed")))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	_, parked = probe.lastParked(a, bare)
	assert.Equal(t, 4, parked, "a change writing no runtime property names nothing")

	arena := &anyenc.Arena{}
	dotted := arena.NewObject()
	dotted.Set(typ+"."+p1, arena.NewString("x"))
	dotted.Set(anytype.TypeId+".name", arena.NewString("n"))
	objects := func(ops ...crdt.Op) crdt.Change {
		return crdt.Change{Dataset: properties.Dataset, Records: []crdt.RecordChange{{Id: bare, Ops: ops}}}
	}
	for _, tc := range []struct {
		name  string
		ch    crdt.Change
		extra []string
		want  []types.DataVersionPair
	}{
		{name: "a multi-field unset", ch: objects(crdt.Op{Type: crdt.OpUnset, Payload: dotted}), want: pairsFor(typ, s1, s2)},
		{name: "a property with no definition", ch: objects(crdt.Op{Type: crdt.OpSet, Path: []string{typ, "nope"}, Payload: arena.NewString("x")}), want: pairsFor(typ, s2)},
		{name: "a static owner", ch: objects(crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: arena.NewString("x")})},
		{name: "membership", ch: objects(crdt.Op{Type: crdt.OpAddToSet, Path: []string{anytype.TypeId, anytype.FieldDirectCollections}, Payload: arena.NewString(coll)})},
		{
			name: "an owner named beside the ops", extra: []string{coll, anytype.TypeId},
			ch:   objects(crdt.Op{Type: crdt.OpSet, Path: []string{typ, p2}, Payload: arena.NewString("x")}),
			want: append(pairsFor(typ, s2), pairsFor(coll, sc2)...),
		},
		{
			name: "every record of the change",
			ch: crdt.Change{Dataset: properties.Dataset, Records: []crdt.RecordChange{
				{Id: bare, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{typ, p1}, Payload: arena.NewString("x")}}},
				{Id: valued, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{coll, c1}, Payload: arena.NewString("x")}}},
			}},
			want: append(pairsFor(typ, s1, s2), pairsFor(coll, sc1, sc2)...),
		},
	} {
		assert.ElementsMatch(t, tc.want, a.pairsOf(tc.ch, tc.extra...), tc.name)
	}
}

// Properties declared by one change share its shortId, and the ids of
// all but the first are not that shortId. A value of any of them names
// the change, and a device without it holds the value back.
func TestDataVersion_PropertiesOfOneChangeShareItsShortId(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx

	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	b.pull(a, typ)
	arena := &anyenc.Arena{}
	var recs []crdt.RecordChange
	for _, name := range []string{"First", "Second"} {
		payload, err := propertyDefPayload(arena, &space.PropertyDraft{Name: name, Kind: space.PropertyKindString})
		require.NoError(t, err)
		recs = append(recs, crdt.RecordChange{Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: payload}}})
	}
	res, err := a.sp.types.writePropertyDefs(ctx, typ, recs...)
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	seed := a.headShortId(typ)
	first, second := seed, seed+":1"
	require.Equal(t, []string{first, second}, res.RecordIds)
	require.Equal(t, map[string]string{first: seed, second: seed}, a.creators(typ))
	_, err = a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Later", Kind: space.PropertyKindString})
	require.NoError(t, err)
	latest := a.headShortId(typ)

	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	change := crdt.Change{Dataset: properties.Dataset, Records: []crdt.RecordChange{{
		Id: obj, Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{typ, second}, Payload: arena.NewString("x")}},
	}}}
	assert.ElementsMatch(t, pairsFor(typ, seed, latest), a.pairsOf(change))

	mres, err := a.sp.Modify(ctx, objectsBatch(obj, setOp(typ, second, "two")))
	require.NoError(t, err)
	require.Empty(t, mres.Rejections)
	require.Equal(t, "two", a.prop(obj, typ, second))
	b.pull(a, obj)
	rows := b.parkedRows(obj)
	require.Len(t, rows, 2, "the create and the value wait for the type's definitions")
	assert.ElementsMatch(t, pairsFor(typ, seed, latest), rows[1].Pending)
	b.pull(a, typ)
	b.settle(a, obj, typ)
	assert.Equal(t, "two", b.prop(obj, typ, second))
	assert.Equal(t, a.creators(typ), b.creators(typ))
}

// A bundle declares several properties in one change. While one device
// adopts a version that gains two, another adds a property of its own:
// a value of the second gained property waits for the declaration on a
// device that holds only the other one.
func TestDataVersion_BundleDeclaredPropertiesGateTheirValues(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c")
	a, b, c := devs[0], devs[1], devs[2]
	ctx := a.ctx
	draft := func(key string) space.PropertyDraft {
		return space.PropertyDraft{Name: key, XKey: key, Kind: space.PropertyKindString}
	}
	for round := range maxRaceRounds {
		id := "tasks" + strconv.Itoa(round)
		request := func(keys ...string) space.EnsureBundleRequest {
			req := space.EnsureBundleRequest{Id: id + "/v1", Name: id, XKey: id}
			for _, key := range keys {
				req.Properties = append(req.Properties, draft(key))
			}
			return req
		}
		bundle, installed, err := a.sp.Bundles().Ensure(ctx, request("p1", "p2"))
		require.NoError(t, err)
		require.True(t, installed)
		root := bundle.RootId
		b.pull(a, root)
		c.pull(a, root)

		_, installed, err = a.sp.Bundles().Ensure(ctx, request("p1", "p2", "p3", "p4"))
		require.NoError(t, err)
		require.False(t, installed)
		gained := a.headShortId(root)
		p3, p4 := bundlePropertyId(root, "p3"), bundlePropertyId(root, "p4")
		created := a.creators(root)
		require.Equal(t, gained, created[p3])
		require.Equal(t, gained, created[p4])
		_, err = c.sp.Types().AddProperty(ctx, root, space.PropertyDraft{Name: "Extra", Kind: space.PropertyKindString})
		require.NoError(t, err)
		byC := c.headShortId(root)
		b.pull(c, root)
		a.pull(c, root)
		otherIsLatest := a.latestShortId(root) == byC

		obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{
			Type: root, InitialProperties: map[string]map[string]any{root: {p4: "four"}},
		})
		require.NoError(t, err)
		b.pull(a, obj)
		rows := b.parkedRows(obj)
		require.Len(t, rows, 1)
		assert.Equal(t, pairsFor(root, gained), rows[0].Pending)
		b.pull(a, root)
		b.settle(a, obj, root)
		require.Equal(t, "four", a.prop(obj, root, p4))
		assert.Equal(t, "four", b.prop(obj, root, p4))
		if otherIsLatest {
			return
		}
	}
	require.Fail(t, neverLatest)
}

// Two devices declare the same bundle property while apart: one record,
// created twice. On each device the record leads to the shortId of one
// of the two declarations, and a value written with it lands on a
// device that holds the other.
func TestDataVersion_PropertyDeclaredTwiceKeepsACreatingShortId(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c")
	a, b, c := devs[0], devs[1], devs[2]
	ctx := a.ctx
	request := func(keys ...string) space.EnsureBundleRequest {
		req := space.EnsureBundleRequest{Id: "tasks/v1", Name: "Tasks", XKey: "tasks", DerivedRoot: true}
		for _, key := range keys {
			req.Properties = append(req.Properties, space.PropertyDraft{Name: key, XKey: key, Kind: space.PropertyKindString})
		}
		return req
	}
	bundle, _, err := a.sp.Bundles().Ensure(ctx, request("p1"))
	require.NoError(t, err)
	root := bundle.RootId
	b.pull(a, root)
	c.pull(a, root)

	_, _, err = a.sp.Bundles().Ensure(ctx, request("p1", "p2"))
	require.NoError(t, err)
	byA := a.headShortId(root)
	_, _, err = c.sp.Bundles().Ensure(ctx, request("p1", "p2"))
	require.NoError(t, err)
	byC := c.headShortId(root)
	require.NotEqual(t, byA, byC)
	b.pull(c, root)
	a.pull(c, root)
	c.pull(a, root)
	p2 := bundlePropertyId(root, "p2")
	for _, d := range []*dvDevice{a, c} {
		assert.Contains(t, []string{byA, byC}, d.creators(root)[p2])
	}
	// A later definition is the latest, so the stamp names p2 on its own.
	_, err = a.sp.Types().AddProperty(ctx, root, space.PropertyDraft{Name: "Later", Kind: space.PropertyKindString})
	require.NoError(t, err)
	latest := a.headShortId(root)

	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{
		Type: root, InitialProperties: map[string]map[string]any{root: {p2: "two"}},
	})
	require.NoError(t, err)
	assert.ElementsMatch(t, pairsFor(root, a.creators(root)[p2], latest), a.lastDataVersion(obj))
	b.pull(a, obj)
	b.pull(a, root)
	b.settle(a, obj, root)
	assert.Contains(t, []string{byA, byC}, b.creators(root)[p2])
	assert.Equal(t, "two", b.prop(obj, root, p2))
}

// A bundle root installed with seeded values names the definitions of
// the values, not the owners it is only filed under. The race repeats
// until another device's property is the installer's latest.
func TestDataVersion_BundleRootNamesItsSeededProperties(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c", "probe")
	a, b, c, probe := devs[0], devs[1], devs[2], devs[3]
	ctx := a.ctx
	shelf, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Shelf"})
	require.NoError(t, err)
	_, err = a.sp.Collections().AddProperty(ctx, shelf, space.PropertyDraft{Name: "Slot", Kind: space.PropertyKindString})
	require.NoError(t, err)
	b.pull(a, shelf)

	for range maxRaceRounds {
		typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Board"})
		require.NoError(t, err)
		b.pull(a, typ)
		c.pull(a, typ)
		seededProp, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Seeded", Kind: space.PropertyKindString})
		require.NoError(t, err)
		seededBy := a.headShortId(typ)
		_, err = c.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Other", Kind: space.PropertyKindString})
		require.NoError(t, err)
		other := c.headShortId(typ)
		b.pull(c, typ) // B holds Other, not Seeded.
		a.pull(c, typ)
		if a.latestShortId(typ) != other {
			continue
		}

		bundle, installed, err := a.sp.Bundles().Ensure(ctx, space.EnsureBundleRequest{
			Id: "board/v1", Name: "Board", DerivedRoot: true, RootType: typ, RootCollections: []string{shelf},
			RootProperties: map[string]map[string]any{typ: {seededProp: "seed"}},
		})
		require.NoError(t, err)
		require.True(t, installed)
		root := bundle.RootId
		require.Equal(t, "seed", a.prop(root, typ, seededProp))

		named, parked := probe.lastParked(a, root)
		require.Equal(t, 1, parked)
		assert.ElementsMatch(t, pairsFor(typ, seededBy, other), named)

		b.pull(a, root)
		rows := b.parkedRows(root)
		require.Len(t, rows, 1)
		assert.Equal(t, pairsFor(typ, seededBy), rows[0].Pending)
		b.pull(a, typ)
		b.settle(a, root, typ)
		assert.Equal(t, "seed", b.prop(root, typ, seededProp))
		return
	}
	require.Fail(t, neverLatest)
}

// A bundle root installed with no seeded value names no definition,
// whatever it is filed under: a device holding none of them applies it.
func TestDataVersion_BundleRootWithoutSeededValuesNamesNothing(t *testing.T) {
	devs := dvDevices(t, "a", "probe")
	a, probe := devs[0], devs[1]
	ctx := a.ctx
	shelf, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Shelf"})
	require.NoError(t, err)
	_, err = a.sp.Collections().AddProperty(ctx, shelf, space.PropertyDraft{Name: "Slot", Kind: space.PropertyKindString})
	require.NoError(t, err)
	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Board"})
	require.NoError(t, err)
	_, err = a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
	require.NoError(t, err)
	require.NotEmpty(t, a.latestShortId(shelf))
	require.NotEmpty(t, a.latestShortId(typ))

	bundle, installed, err := a.sp.Bundles().Ensure(ctx, space.EnsureBundleRequest{
		Id: "board/v1", Name: "Board", DerivedRoot: true, RootType: typ, RootCollections: []string{shelf},
	})
	require.NoError(t, err)
	require.True(t, installed)
	root := bundle.RootId

	assert.Empty(t, a.lastDataVersion(root))
	_, parked := probe.lastParked(a, root)
	assert.Zero(t, parked)
	row, err := probe.sp.Objects().Get(ctx, root)
	require.NoError(t, err)
	assert.Equal(t, typ, row.GetString(anytype.TypeId, anytype.FieldType))
}

// A copy names the definitions of every value and record it carries:
// those of its type, of the collection it is filed under and of a
// collection it inherits from, and of its type's dataset. One device
// adds a property to the inherited collection while another adds one of
// its own; a third holds only the latter when the copy arrives.
func TestDataVersion_CopyNamesTheDefinitionsOfWhatItCarries(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c", "probe")
	a, b, c, probe := devs[0], devs[1], devs[2], devs[3]
	ctx := a.ctx
	text := func(name string) space.PropertyDraft {
		return space.PropertyDraft{Name: name, Kind: space.PropertyKindString}
	}
	for range maxRaceRounds {
		shelf, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Shelf"})
		require.NoError(t, err)
		slot, err := a.sp.Collections().AddProperty(ctx, shelf, text("Slot"))
		require.NoError(t, err)
		box, err := a.sp.Collections().Create(ctx, space.CollectionCreateParams{Name: "Box", ParentId: shelf})
		require.NoError(t, err)
		label, err := a.sp.Collections().AddProperty(ctx, box, text("Label"))
		require.NoError(t, err)
		typ, ds, _ := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
		status, err := a.sp.Types().AddProperty(ctx, typ, text("Status"))
		require.NoError(t, err)
		for _, d := range []*dvDevice{b, c} {
			for _, id := range []string{shelf, box, typ} {
				d.pull(a, id)
			}
		}
		src, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{
			Type: typ, Collections: []string{box},
			InitialProperties: map[string]map[string]any{box: {label: "l"}, shelf: {slot: "s"}, typ: {status: "open"}},
		})
		require.NoError(t, err)
		ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: src, Dataset: ds, Records: []space.UpsertRecord{{
			Id: "r1", Fields: map[string]any{"title": "t"},
		}}})
		require.NoError(t, err)
		require.Empty(t, ures.Rejections)

		extra, err := a.sp.Collections().AddProperty(ctx, shelf, text("Extra"))
		require.NoError(t, err)
		extraBy := a.headShortId(shelf)
		res, err := a.sp.Properties().Set(ctx, src, shelf, map[string]any{extra: "e"})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		_, err = c.sp.Collections().AddProperty(ctx, shelf, text("Other"))
		require.NoError(t, err)
		byC := c.headShortId(shelf)
		b.pull(c, shelf) // B holds Other, not Extra.
		a.pull(c, shelf)
		otherIsLatest := a.latestShortId(shelf) == byC

		dup, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{From: src})
		require.NoError(t, err)
		values := func(d *dvDevice) []string {
			return []string{d.prop(dup, box, label), d.prop(dup, shelf, slot), d.prop(dup, shelf, extra), d.prop(dup, typ, status)}
		}
		require.Equal(t, []string{"l", "s", "e", "open"}, values(a))
		require.Equal(t, []string{"t"}, a.record(dup, ds, "r1", "title"))

		// A device with none of the definitions waits for all a change names.
		probe.pull(a, dup)
		rows := probe.parkedRows(dup)
		require.Len(t, rows, 2)
		assert.ElementsMatch(t, slices.Concat(
			pairsFor(box, a.creators(box)[label], a.latestShortId(box)),
			pairsFor(shelf, a.creators(shelf)[slot], extraBy, a.latestShortId(shelf)),
			pairsFor(typ, a.creators(typ)[status], a.latestShortId(typ)),
		), rows[0].Pending, "the values")
		compiled, ok := a.sp.store.RuntimeDataset(ds)
		require.True(t, ok)
		assert.ElementsMatch(t,
			pairsFor(typ, slices.Concat(compiled.ShortIds, compiled.FieldShortIds["title"], []string{a.latestShortId(typ)})...),
			rows[1].Pending, "the records")

		b.pull(a, dup)
		rows = b.parkedRows(dup)
		require.Len(t, rows, 1)
		assert.Equal(t, pairsFor(shelf, extraBy), rows[0].Pending)
		b.pull(a, shelf)
		b.settle(a, dup, shelf)
		assert.Equal(t, values(a), values(b))
		assert.Equal(t, []string{"t"}, b.record(dup, ds, "r1", "title"))
		if otherIsLatest {
			return
		}
	}
	require.Fail(t, neverLatest)
}

// A change to a runtime dataset names what every reader of it must
// hold: the heads, the stamped fields and the removals of the type's
// dataset definitions, the latest definition, and each field written.
func TestDataVersion_DatasetChangeNamesHeadsFieldsAndRemovals(t *testing.T) {
	devs := dvDevices(t, "a", "probe")
	a, probe := devs[0], devs[1]
	ctx := a.ctx

	typ, ds, headId := logType(t, a,
		space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString},
		space.DatasetFieldDraft{Key: "doomed", Kind: space.PropertyKindString, Required: true},
	)
	head := a.headShortId(typ)
	addField := func(draft space.DatasetFieldDraft) string {
		t.Helper()
		_, err := a.sp.Types().AddDatasetField(ctx, typ, headId, draft)
		require.NoError(t, err)
		return a.headShortId(typ)
	}
	one := addField(space.DatasetFieldDraft{Key: "one", Kind: space.PropertyKindString})
	two := addField(space.DatasetFieldDraft{Key: "two", Kind: space.PropertyKindString})
	stamped := addField(space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
	defs, err := a.sp.Types().Datasets(ctx, typ)
	require.NoError(t, err)
	doomed := slices.IndexFunc(defs[0].Fields, func(f space.DatasetFieldDef) bool { return f.Key == "doomed" })
	require.GreaterOrEqual(t, doomed, 0)
	require.Equal(t, head+":1", defs[0].Fields[doomed].Id, "declared second by the head's change")
	require.NoError(t, a.sp.Types().RemoveDatasetField(ctx, typ, defs[0].Fields[doomed].Id))
	removal := a.headShortId(typ)
	_, err = a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Later", Kind: space.PropertyKindString})
	require.NoError(t, err)
	latest := a.headShortId(typ)

	compiled, ok := a.sp.store.RuntimeDataset(ds)
	require.True(t, ok)
	assert.ElementsMatch(t, []string{head, stamped, removal}, compiled.ShortIds)
	assert.Equal(t, map[string][]string{"title": {head}, "one": {one}, "two": {two}, "by": {stamped}}, compiled.FieldShortIds)

	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
		Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "one", Value: "1"}},
	}}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	named, parked := probe.lastParked(a, obj)
	require.Equal(t, 2, parked)
	assert.ElementsMatch(t, pairsFor(typ, head, stamped, removal, latest, one), named, "a write")

	ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: obj, Dataset: ds, Records: []space.UpsertRecord{{
		Id: "r2", Fields: map[string]any{"title": "t", "two": "2"},
	}}})
	require.NoError(t, err)
	require.Empty(t, ures.Rejections)
	named, parked = probe.lastParked(a, obj)
	require.Equal(t, 3, parked)
	assert.ElementsMatch(t, pairsFor(typ, head, stamped, removal, latest, two), named, "an upsert")

	res, err = a.sp.Delete(ctx, space.DeleteBatch{ObjectId: obj, Dataset: ds, RecordIds: []string{"r1"}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	named, parked = probe.lastParked(a, obj)
	require.Equal(t, 4, parked)
	assert.ElementsMatch(t, pairsFor(typ, head, stamped, removal, latest), named, "a delete")
}

// One device changes what a write to a dataset must satisfy, by
// removing a required or a stamped field or by adding a stamped one,
// while another adds an unrelated field. A record written against the
// result waits, on a device that holds only the unrelated field, for
// the change it depends on.
func TestDataVersion_DatasetWriteWaitsForRemovalsAndStampedFields(t *testing.T) {
	removeField := func(key string) func(t *testing.T, a *dvDevice, typ, headId string) {
		return func(t *testing.T, a *dvDevice, typ, _ string) {
			defs, err := a.sp.Types().Datasets(a.ctx, typ)
			require.NoError(t, err)
			i := slices.IndexFunc(defs[0].Fields, func(f space.DatasetFieldDef) bool { return f.Key == key })
			require.GreaterOrEqual(t, i, 0)
			require.NoError(t, a.sp.Types().RemoveDatasetField(a.ctx, typ, defs[0].Fields[i].Id))
		}
	}
	addStamp := func(key string, stamp space.Stamp) func(t *testing.T, a *dvDevice, typ, headId string) {
		return func(t *testing.T, a *dvDevice, typ, headId string) {
			_, err := a.sp.Types().AddDatasetField(a.ctx, typ, headId, space.DatasetFieldDraft{Key: key, Stamp: stamp})
			require.NoError(t, err)
		}
	}
	title := space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString, MutableBy: space.MutableByAnyone}
	doomed := space.DatasetFieldDraft{Key: "doomed", Kind: space.PropertyKindString, Required: true}
	for _, tc := range []struct {
		name    string
		dataset space.DatasetDraft
		change  func(t *testing.T, a *dvDevice, typ, headId string)
		// update writes to a record that exists before the change.
		update bool
		// stamped is the field the write stamps on the writer.
		stamped string
		fields  []string
	}{
		{
			name:    "a required field removed",
			dataset: space.DatasetDraft{Fields: []space.DatasetFieldDraft{title, doomed}},
			change:  removeField("doomed"),
			fields:  []string{"title"},
		},
		{
			name:    "a required field of a dynamic dataset removed",
			dataset: space.DatasetDraft{Dynamic: true, Fields: []space.DatasetFieldDraft{title, doomed}},
			change:  removeField("doomed"),
			fields:  []string{"title"},
		},
		{
			name:    "a stamped field removed",
			dataset: space.DatasetDraft{Fields: []space.DatasetFieldDraft{title, {Key: "by", Stamp: space.StampCreator}}},
			change:  removeField("by"),
			fields:  []string{"title", "by"},
		},
		{
			name:    "a creator stamp added",
			dataset: space.DatasetDraft{Fields: []space.DatasetFieldDraft{title}},
			change:  addStamp("by", space.StampCreator),
			stamped: "by",
			fields:  []string{"title", "by"},
		},
		{
			name:    "a create-time stamp added",
			dataset: space.DatasetDraft{Fields: []space.DatasetFieldDraft{title}},
			change:  addStamp("at", space.StampCreateTime),
			stamped: "at",
			fields:  []string{"title", "at"},
		},
		{
			name:    "a modify-time stamp added, an update",
			dataset: space.DatasetDraft{Fields: []space.DatasetFieldDraft{title}},
			change:  addStamp("changed", space.StampModifyTime),
			update:  true,
			stamped: "changed",
			fields:  []string{"title", "changed"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			devs := dvDevices(t, "a", "b", "c")
			a, b, c := devs[0], devs[1], devs[2]
			ctx := a.ctx
			upsert := func(obj, ds string) {
				t.Helper()
				ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: obj, Dataset: ds, Records: []space.UpsertRecord{{
					Id: "r1", Fields: map[string]any{"title": "t"},
				}}})
				require.NoError(t, err)
				require.Empty(t, ures.Rejections)
			}
			for range maxRaceRounds {
				typ, ds, headId := logTypeOf(t, a, tc.dataset)
				b.pull(a, typ)
				c.pull(a, typ)
				obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
				require.NoError(t, err)
				if tc.update {
					upsert(obj, ds)
				}
				tc.change(t, a, typ, headId)
				depends := a.headShortId(typ)
				_, err = c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "other", Kind: space.PropertyKindString})
				require.NoError(t, err)
				byC := c.headShortId(typ)
				b.pull(c, typ)
				a.pull(c, typ)
				otherIsLatest := a.latestShortId(typ) == byC

				if tc.update {
					res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
						Id: "r1", Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "t2"}},
					}}})
					require.NoError(t, err)
					require.Empty(t, res.Rejections)
				} else {
					upsert(obj, ds)
				}
				want := a.recordJSON(obj, ds, "r1", tc.fields...)
				require.NotNil(t, want)
				if tc.stamped != "" {
					require.NotEmpty(t, want[slices.Index(tc.fields, tc.stamped)], "the writer stamps %s", tc.stamped)
				}

				b.pull(a, obj)
				rows := b.parkedRows(obj)
				require.Len(t, rows, 1)
				assert.Equal(t, pairsFor(typ, depends), rows[0].Pending)
				b.pull(a, typ)
				b.settle(a, obj, typ)
				assert.Equal(t, want, b.recordJSON(obj, ds, "r1", tc.fields...))
				if otherIsLatest {
					return
				}
			}
			require.Fail(t, neverLatest)
		})
	}
}

// Two devices declare the same dataset while apart: the type holds two
// heads of it. A write names both, and a device that holds one waits
// for the other. The race repeats until the head that device holds is
// the writer's latest, so the object's create passes there.
func TestDataVersion_DatasetWriteNamesEveryHead(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c")
	a, b, c := devs[0], devs[1], devs[2]
	ctx := a.ctx
	part := space.PartDraft{Key: "log", Datasets: []space.DatasetDraft{{
		Key: "log", IdRule: space.IdUser,
		Fields: []space.DatasetFieldDraft{{Key: "title", Kind: space.PropertyKindString}},
	}}}

	for range maxRaceRounds {
		typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
		require.NoError(t, err)
		b.pull(a, typ)
		c.pull(a, typ)
		_, err = a.sp.Types().AddPart(ctx, typ, part)
		require.NoError(t, err)
		headA := a.headShortId(typ)
		_, err = c.sp.Types().AddPart(ctx, typ, part)
		require.NoError(t, err)
		headC := c.headShortId(typ)
		b.pull(c, typ)
		a.pull(c, typ)
		if a.latestShortId(typ) != headC {
			continue
		}
		ds := types.CollectionName(typ, "log")
		compiled, ok := a.sp.store.RuntimeDataset(ds)
		require.True(t, ok)
		assert.ElementsMatch(t, []string{headA, headC}, compiled.ShortIds)

		obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)
		res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
			Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "t"}},
		}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)

		b.pull(a, obj)
		rows := b.parkedRows(obj)
		require.Len(t, rows, 1)
		assert.Equal(t, ds, rows[0].Dataset)
		assert.Equal(t, pairsFor(typ, headA), rows[0].Pending)
		b.pull(a, typ)
		b.settle(a, obj, typ)
		assert.Equal(t, []string{"t"}, a.record(obj, ds, "r1", "title"))
		assert.Equal(t, []string{"t"}, b.record(obj, ds, "r1", "title"))
		return
	}
	require.Fail(t, neverLatest)
}

// A local write to a runtime dataset sets its value and adds no change
// to the tree: it names no definition.
func TestModify_LocalWriteToARuntimeDatasetAddsNoChange(t *testing.T) {
	a := newDvDevice(t, "a")
	ctx := a.ctx
	typ, ds, _ := logType(t, a,
		space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString},
		space.DatasetFieldDraft{Key: "pin", Kind: space.PropertyKindString, Scope: space.ScopeLocal, MutableBy: space.MutableByAnyone},
	)
	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: obj, Dataset: ds, Records: []space.UpsertRecord{{
		Id: "r1", Fields: map[string]any{"title": "t"},
	}}})
	require.NoError(t, err)
	require.Empty(t, ures.Rejections)
	heads, stamp := a.heads(obj), a.lastDataVersion(obj)
	require.NotEmpty(t, stamp)

	res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Scope: space.ScopeLocal, Records: []space.RecordModify{{
		Id: "r1", Ops: []space.Op{{Type: space.OpSet, Path: "pin", Value: "top"}},
	}}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	assert.Empty(t, res.ChangeId)
	assert.Equal(t, []string{"t", "top"}, a.record(obj, ds, "r1", "title", "pin"))
	assert.Equal(t, heads, a.heads(obj))
	assert.Equal(t, stamp, a.lastDataVersion(obj))
}

// A type carries its own records. A local write to a field that the
// type's load applied is written by that field's definition.
func TestModify_LocalWriteOnAFieldItsLoadApplied(t *testing.T) {
	devs := dvDevices(t, "a", "c")
	a, c := devs[0], devs[1]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: typ, Dataset: ds, Records: []space.UpsertRecord{{
		Id: "r1", Fields: map[string]any{"title": "t"},
	}}})
	require.NoError(t, err)
	require.Empty(t, ures.Rejections)
	c.pull(a, typ)
	_, err = c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{
		Key: "pin", Kind: space.PropertyKindString, Scope: space.ScopeLocal, MutableBy: space.MutableByAnyone,
	})
	require.NoError(t, err)
	a.sp.store.Drop(typ)
	a.storeOnly(c, typ)

	res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: typ, Dataset: ds, Scope: space.ScopeLocal, Records: []space.RecordModify{{
		Id: "r1", Ops: []space.Op{{Type: space.OpSet, Path: "pin", Value: "top"}},
	}}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
	assert.Equal(t, []string{"t", "top"}, a.record(typ, ds, "r1", "title", "pin"))
}

// A local-scope write meets an eviction, and the reload applies the
// definition of the field it writes: the retry writes on an object
// loaded again for the dataset.
func TestModify_LocalWriteRetryOnAFieldItsReloadApplied(t *testing.T) {
	devs := dvDevices(t, "a", "c")
	a, c := devs[0], devs[1]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	_, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: typ, Dataset: ds, Records: []space.UpsertRecord{{
		Id: "r1", Fields: map[string]any{"title": "t"},
	}}})
	require.NoError(t, err)
	c.pull(a, typ)
	_, err = c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{
		Key: "pin", Kind: space.PropertyKindString, Scope: space.ScopeLocal, MutableBy: space.MutableByAnyone,
	})
	require.NoError(t, err)
	evicted, err := a.sp.store.GetCurrent(ctx, typ, ds)
	require.NoError(t, err)
	a.sp.store.Drop(typ)
	a.storeOnly(c, typ)
	change := crdt.Change{Dataset: ds, Records: []crdt.RecordChange{{Id: "r1", Ops: []crdt.Op{
		{Type: crdt.OpSet, Path: []string{"pin"}, Payload: (&anyenc.Arena{}).NewString("top")},
	}}}}

	res, err := a.sp.localSetRetry(ctx, evicted, typ, change)
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	assert.Equal(t, []string{"t", "top"}, a.record(typ, ds, "r1", "title", "pin"))
}

// ModifyMany writes one change per batch, each naming the definitions
// of its own dataset.
func TestDataVersion_ModifyManyStampsEveryBatch(t *testing.T) {
	devs := dvDevices(t, "a", "c", "probe")
	a, c, probe := devs[0], devs[1], devs[2]
	ctx := a.ctx
	typ, ds, _ := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	status, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Status", Kind: space.PropertyKindString})
	require.NoError(t, err)
	_, err = a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Later", Kind: space.PropertyKindString})
	require.NoError(t, err)
	latest := a.headShortId(typ)
	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	_, created := probe.lastParked(a, obj)
	record := func(id string) space.ModifyBatch {
		return space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
			Id: id, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: id}},
		}}}
	}

	many, err := a.sp.ModifyMany(ctx, []space.ModifyBatch{record("r1"), objectsBatch(obj, setOp(typ, status, "open")), record("r2")})
	require.NoError(t, err)
	require.Len(t, many, 3)
	for _, res := range many {
		require.Empty(t, res.Rejections)
	}

	compiled, ok := a.sp.store.RuntimeDataset(ds)
	require.True(t, ok)
	ofRecord := pairsFor(typ, slices.Concat(compiled.ShortIds, compiled.FieldShortIds["title"], []string{latest})...)
	probe.pull(a, obj)
	rows := probe.parkedRows(obj)
	require.Len(t, rows, created+3)
	rows = rows[created:]
	assert.ElementsMatch(t, ofRecord, rows[0].Pending)
	assert.ElementsMatch(t, pairsFor(typ, a.creators(typ)[status], latest), rows[1].Pending)
	assert.ElementsMatch(t, ofRecord, rows[2].Pending)

	c.pull(a, typ)
	c.pull(a, obj)
	c.settle(a, obj, typ)
	assert.Equal(t, "open", c.prop(obj, typ, status))
	assert.Equal(t, []string{"r1"}, c.record(obj, ds, "r1", "title"))
	assert.Equal(t, []string{"r2"}, c.record(obj, ds, "r2", "title"))
}

// A record reaches a peer before the two fields its type gained, which
// then arrive in one delivery. The drain the first field wakes finds
// the second one stored too: the record is replayed by both.
func TestDataVersion_FieldsOfOneDeliveryReachARecordThatWaited(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx
	// A drain that replays by the old schema loses the value in about
	// one round of four.
	for round := range 24 {
		typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
		b.pull(a, typ)
		for _, key := range []string{"one", "two"} {
			_, err := a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: key, Kind: space.PropertyKindString})
			require.NoError(t, err)
		}
		obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)
		res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
			Id: "r1", Upsert: true, Ops: []space.Op{
				{Type: space.OpSet, Path: "title", Value: "t"},
				{Type: space.OpSet, Path: "two", Value: "2"},
			},
		}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		b.pull(a, obj)
		require.NotEmpty(t, b.parkedRows(obj))

		b.pull(a, typ)
		b.settle(a, obj, typ)

		require.Empty(t, b.parkedRows(obj))
		require.Equal(t, []string{"t", "2"}, b.record(obj, ds, "r1", "title", "two"), "round %d", round)
	}
}

// Two devices each remove another one of a dataset's last two fields. The
// merge leaves it invalid on both, and an edit written before the removals
// waits on the device it reaches after them until its field is declared again.
func TestDataVersion_ConcurrentRemovalsOfTheLastFields(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx
	text := space.DatasetFieldDraft{Key: "text", Kind: space.PropertyKindString, MutableBy: space.MutableByAnyone}
	typ, ds, headId := logType(t, a, text, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	write := func(d *dvDevice, id, value string) {
		t.Helper()
		res, err := d.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
			Id: id, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "text", Value: value}},
		}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
	}
	remove := func(d *dvDevice, key string) {
		t.Helper()
		defs, err := d.sp.Types().Datasets(ctx, typ)
		require.NoError(t, err)
		i := slices.IndexFunc(defs[0].Fields, func(f space.DatasetFieldDef) bool { return f.Key == key })
		require.GreaterOrEqual(t, i, 0)
		require.NoError(t, d.sp.Types().RemoveDatasetField(ctx, typ, defs[0].Fields[i].Id))
	}
	write(a, "r1", "old")
	b.pull(a, typ)
	b.pull(a, obj)
	require.Equal(t, []string{"old"}, b.record(obj, ds, "r1", "text"))

	write(a, "r1", "new")
	remove(a, "title")
	remove(b, "text")
	a.pull(b, typ)
	b.pull(a, typ)
	b.pull(a, obj)
	b.settle(a, typ, obj)
	for _, d := range devs {
		defs, err := d.sp.Types().Datasets(ctx, typ)
		require.NoError(t, err)
		require.Len(t, defs, 1)
		assert.True(t, defs[0].Invalid)
		_, err = d.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)
	}
	rows := b.parkedRows(obj)
	require.Len(t, rows, 1)
	assert.Empty(t, rows[0].Pending, "it waits for the dataset, not for a definition")

	_, err = a.sp.Types().AddDatasetField(ctx, typ, headId, text)
	require.NoError(t, err)
	b.pull(a, typ)
	b.settle(a, typ, obj)
	assert.Empty(t, b.parkedRows(obj))
	for _, d := range devs {
		assert.Equal(t, []string{"new"}, d.record(obj, ds, "r1", "text"))
	}
	write(b, "r2", "after")
	a.pull(b, obj)
	a.settle(b, typ, obj)
	assert.Equal(t, []string{"after"}, a.record(obj, ds, "r2", "text"))
}

// A stamped field lands and the object is evicted while a call writes
// its third batch. That batch is written on the reloaded object and
// stamped again; the fourth, written on that object too, names the
// field as well, so a peer applies it once it holds the field.
func TestDataVersion_ModifyManyStampsBatchesWrittenAfterAReload(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	b.pull(a, typ)
	id, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	recs := []string{"r1", "r2", "r3", "r4"}
	batches := make([]space.ModifyBatch, len(recs))
	for i, rec := range recs {
		batches[i] = space.ModifyBatch{ObjectId: id, Dataset: ds, Records: []space.RecordModify{{
			Id: rec, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: rec}},
		}}}
	}
	a.atWriteGate(nil, nil, func() {
		_, err := a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
		require.NoError(t, err)
		a.sp.store.Drop(id)
	})

	_, err = a.sp.ModifyMany(ctx, batches)
	require.NoError(t, err)

	b.pull(a, id)
	require.Len(t, b.parkedRows(id), 2, "the batches written after the reload wait for the field")
	b.pull(a, typ)
	b.settle(a, id, typ)
	for i, rec := range recs {
		onA := a.record(id, ds, rec, "title", "by")
		require.Len(t, onA, 2, rec)
		assert.Equal(t, i >= 2, onA[1] != "", "%s: stamped only when written after the reload", rec)
		assert.Equal(t, onA, b.record(id, ds, rec, "title", "by"), rec)
	}
}

// A stamped field lands while a call writes its batches, after the
// batch in flight was stamped. That batch is written without the field
// and names none; every later batch is written on an object loaded
// again for the field and names it, whether or not an eviction reloaded
// the object before the field landed.
func TestDataVersion_ModifyManyNamesAFieldLandedBetweenBatches(t *testing.T) {
	for name, evictFirst := range map[string]bool{"no reload before": false, "after a reload": true} {
		t.Run(name, func(t *testing.T) {
			devs := dvDevices(t, "a", "b")
			a, b := devs[0], devs[1]
			ctx := a.ctx
			typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
			b.pull(a, typ)
			id, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
			require.NoError(t, err)
			recs := []string{"r1", "r2", "r3"}
			batches := make([]space.ModifyBatch, len(recs))
			for i, rec := range recs {
				batches[i] = space.ModifyBatch{ObjectId: id, Dataset: ds, Records: []space.RecordModify{{
					Id: rec, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: rec}},
				}}}
			}
			// The second ask is the retry of the first batch after an
			// eviction, the second batch without one.
			var evict func()
			stampedFrom := 2
			if evictFirst {
				evict = func() { a.sp.store.Drop(id) }
				stampedFrom = 1
			}
			a.atWriteGate(evict, func() {
				_, err := a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
				require.NoError(t, err)
			})

			_, err = a.sp.ModifyMany(ctx, batches)
			require.NoError(t, err)

			b.pull(a, id)
			require.Len(t, b.parkedRows(id), len(recs)-stampedFrom, "the batches that name the field wait for it")
			b.pull(a, typ)
			b.settle(a, id, typ)
			for i, rec := range recs {
				onA := a.record(id, ds, rec, "title", "by")
				require.Len(t, onA, 2, rec)
				assert.Equal(t, i >= stampedFrom, onA[1] != "", "%s: stamped only when written after the field landed", rec)
				assert.Equal(t, onA, b.record(id, ds, rec, "title", "by"), rec)
			}
		})
	}
}

// A type carries records of two datasets. The first batch meets an
// eviction and its reload applies a stamped field of the second
// dataset: the object is current for the first dataset only. The second
// batch is written on an object loaded again for its own dataset, and
// names the field.
func TestDataVersion_ModifyManyLoadsEachBatchCurrentForItsDataset(t *testing.T) {
	devs := dvDevices(t, "a", "c")
	a, c := devs[0], devs[1]
	ctx := a.ctx
	typ, ds1, _ := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	_, err := a.sp.Types().AddPart(ctx, typ, space.PartDraft{Key: "log2", Datasets: []space.DatasetDraft{{
		Key: "log2", IdRule: space.IdUser, Fields: []space.DatasetFieldDraft{{Key: "title", Kind: space.PropertyKindString}},
	}}})
	require.NoError(t, err)
	defs, err := a.sp.Types().Datasets(ctx, typ)
	require.NoError(t, err)
	second := slices.IndexFunc(defs, func(d space.DatasetDef) bool { return d.Collection != ds1 })
	require.GreaterOrEqual(t, second, 0)
	ds2 := defs[second].Collection
	c.pull(a, typ)
	_, err = c.sp.Types().AddDatasetField(ctx, typ, defs[second].Id, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
	require.NoError(t, err)
	stamped := c.headShortId(typ)
	a.atWriteGate(func() {
		a.sp.store.Drop(typ)
		a.storeOnly(c, typ)
	})
	batch := func(ds, rec string) space.ModifyBatch {
		return space.ModifyBatch{ObjectId: typ, Dataset: ds, Records: []space.RecordModify{{
			Id: rec, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: rec}},
		}}}
	}

	many, err := a.sp.ModifyMany(ctx, []space.ModifyBatch{batch(ds1, "r1"), batch(ds2, "r2")})
	require.NoError(t, err)
	for _, res := range many {
		require.Empty(t, res.Rejections)
	}

	assert.Contains(t, a.lastDataVersion(typ), types.DataVersionPair{TypeId: typ, ShortId: stamped})
	want := a.record(typ, ds2, "r2", "title", "by")
	require.Len(t, want, 2)
	assert.NotEmpty(t, want[1], "the batch stamps by the field the reload applied")
	c.pull(a, typ)
	c.settle(a, typ)
	assert.Equal(t, want, c.record(typ, ds2, "r2", "title", "by"))
}

// A write to a dataset no type declares fails with the unknown-dataset
// error on every route; Modify and Delete fail before the object loads.
func TestModify_UnknownDatasetFailsOnEveryRoute(t *testing.T) {
	a := newDvDevice(t, "a")
	ctx := a.ctx
	batch := space.ModifyBatch{ObjectId: "no-such-object", Dataset: "nobody_declares", Records: []space.RecordModify{{
		Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "t"}},
	}}}

	_, err := a.sp.Modify(ctx, batch)
	require.ErrorIs(t, err, space.ErrDatasetUnknown)
	local := batch
	local.Scope = space.ScopeLocal
	local.Records = []space.RecordModify{{Id: "r1", Ops: batch.Records[0].Ops}}
	_, err = a.sp.Modify(ctx, local)
	require.ErrorIs(t, err, space.ErrDatasetUnknown)
	_, err = a.sp.Delete(ctx, space.DeleteBatch{ObjectId: batch.ObjectId, Dataset: batch.Dataset, RecordIds: []string{"r1"}})
	require.ErrorIs(t, err, space.ErrDatasetUnknown)

	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	batch.ObjectId, err = a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	_, err = a.sp.ModifyMany(ctx, []space.ModifyBatch{batch})
	require.ErrorIs(t, err, space.ErrDatasetUnknown)

	// The dataset is checked before the values are encoded.
	batch.Records[0].Ops[0].Value = make(chan int)
	_, err = a.sp.Modify(ctx, batch)
	require.ErrorIs(t, err, space.ErrDatasetUnknown)
	_, err = a.sp.ModifyMany(ctx, []space.ModifyBatch{batch})
	require.ErrorIs(t, err, space.ErrDatasetUnknown)
}

// An object evicted between the stamp and the write is reloaded with
// the definitions that landed meanwhile: the retried change names them.
func TestDataVersion_RetryNamesDefinitionsLandedMeanwhile(t *testing.T) {
	devs := dvDevices(t, "a", "b")
	a, b := devs[0], devs[1]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	b.pull(a, typ)
	id, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	obj, err := a.sp.store.Get(ctx, id)
	require.NoError(t, err)
	change := crdt.Change{Dataset: ds, Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{
		{Type: crdt.OpSet, Path: []string{"title"}, Payload: (&anyenc.Arena{}).NewString("t")},
	}}}}
	change.DataVersion, err = a.sp.store.DataVersionForChange(ctx, &change)
	require.NoError(t, err)

	_, err = a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
	require.NoError(t, err)
	stamped := a.headShortId(typ)
	a.sp.store.EnsureDatasetRegistered(ctx, id, ds)
	_, err = obj.LocalWrite(ctx, change)
	require.ErrorIs(t, err, object.ErrClosed)
	res, err := a.sp.localWriteRetry(ctx, obj, id, change)
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	b.pull(a, id)
	rows := b.parkedRows(id)
	require.Len(t, rows, 1)
	assert.Equal(t, pairsFor(typ, stamped), rows[0].Pending)
	b.pull(a, typ)
	b.settle(a, id, typ)
	want := a.record(id, ds, "r1", "title", "by")
	require.Len(t, want, 2)
	require.NotEmpty(t, want[1])
	assert.Equal(t, want, b.record(id, ds, "r1", "title", "by"))
}

// A write stamped while its type had no definition carries no pair. The
// property it sets lands before the retry: the retried change names it.
func TestDataVersion_RetryNamesAPropertyLandedAfterAnEmptyStamp(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c")
	a, b, c := devs[0], devs[1], devs[2]
	ctx := a.ctx
	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	b.pull(a, typ)
	c.pull(a, typ)
	propId, err := c.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
	require.NoError(t, err)
	declared := c.headShortId(typ)
	id, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	obj, err := a.sp.store.Get(ctx, id)
	require.NoError(t, err)
	change := crdt.Change{Dataset: properties.Dataset, Records: []crdt.RecordChange{{Id: id, Ops: []crdt.Op{
		{Type: crdt.OpSet, Path: []string{typ, propId}, Payload: (&anyenc.Arena{}).NewString("t")},
	}}}}
	change.DataVersion, err = a.sp.store.DataVersionForChange(ctx, &change)
	require.NoError(t, err)
	require.Empty(t, change.DataVersion)

	a.pull(c, typ)
	a.sp.store.Drop(id)
	_, err = obj.LocalWrite(ctx, change)
	require.ErrorIs(t, err, object.ErrClosed)
	res, err := a.sp.localWriteRetry(ctx, obj, id, change)
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	b.pull(a, id)
	rows := b.parkedRows(id)
	require.Len(t, rows, 1)
	assert.Equal(t, pairsFor(typ, declared), rows[0].Pending)
	b.pull(c, typ)
	b.settle(a, id, typ)
	assert.Equal(t, "t", b.prop(id, typ, propId))
}

// A type carries its own records, and its load applies the definitions
// its tree holds. A write that follows names the field that load
// brought in and applies by it, on the writer as on a peer.
func TestDataVersion_WriteNamesDefinitionsItsLoadApplied(t *testing.T) {
	upsert := space.RecordModify{Id: "r2", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "title", Value: "t"}}}
	for _, tc := range []struct {
		name   string
		write  func(a *dvDevice, typ, ds string) error
		record string
	}{
		{"modify", func(a *dvDevice, typ, ds string) error {
			res, err := a.sp.Modify(a.ctx, space.ModifyBatch{ObjectId: typ, Dataset: ds, Records: []space.RecordModify{upsert}})
			require.Empty(a.t, res.Rejections)
			return err
		}, "r2"},
		{"modify many", func(a *dvDevice, typ, ds string) error {
			_, err := a.sp.ModifyMany(a.ctx, []space.ModifyBatch{{ObjectId: typ, Dataset: ds, Records: []space.RecordModify{upsert}}})
			return err
		}, "r2"},
		{"delete", func(a *dvDevice, typ, ds string) error {
			_, err := a.sp.Delete(a.ctx, space.DeleteBatch{ObjectId: typ, Dataset: ds, RecordIds: []string{"r1"}})
			return err
		}, "r1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			devs := dvDevices(t, "a", "c")
			a, c := devs[0], devs[1]
			ctx := a.ctx
			typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
			ures, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: typ, Dataset: ds, Records: []space.UpsertRecord{{
				Id: "r1", Fields: map[string]any{"title": "t"},
			}}})
			require.NoError(t, err)
			require.Empty(t, ures.Rejections)
			c.pull(a, typ)
			_, err = c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
			require.NoError(t, err)
			stamped := c.headShortId(typ)

			a.sp.store.Drop(typ)
			a.storeOnly(c, typ)
			require.NotContains(t, a.pairsOf(crdt.Change{Dataset: ds}), types.DataVersionPair{TypeId: typ, ShortId: stamped},
				"the field is stored, not applied")
			require.NoError(t, tc.write(a, typ, ds))

			assert.Contains(t, a.lastDataVersion(typ), types.DataVersionPair{TypeId: typ, ShortId: stamped})
			want := a.record(typ, ds, tc.record, "title", "by")
			if tc.record == "r2" {
				require.Len(t, want, 2)
				assert.NotEmpty(t, want[1], "the write stamps by the field its load applied")
			}
			c.pull(a, typ)
			c.settle(a, typ)
			assert.Equal(t, want, c.record(typ, ds, tc.record, "title", "by"))
		})
	}
}

// A write retried on a type that carries its own records applies by the
// definitions its reload applied, on the writer as on a peer.
func TestDataVersion_RetryAppliesByDefinitionsItsReloadApplied(t *testing.T) {
	devs := dvDevices(t, "a", "c")
	a, c := devs[0], devs[1]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	c.pull(a, typ)
	_, err := c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
	require.NoError(t, err)
	stamped := c.headShortId(typ)
	a.sp.store.EnsureDatasetRegistered(ctx, typ, ds)
	obj, err := a.sp.store.Get(ctx, typ)
	require.NoError(t, err)
	change := crdt.Change{Dataset: ds, Records: []crdt.RecordChange{{Id: "r1", Upsert: true, Ops: []crdt.Op{
		{Type: crdt.OpSet, Path: []string{"title"}, Payload: (&anyenc.Arena{}).NewString("t")},
	}}}}
	change.DataVersion, err = a.sp.store.DataVersionForChange(ctx, &change)
	require.NoError(t, err)

	a.sp.store.Drop(typ)
	a.storeOnly(c, typ)
	_, err = obj.LocalWrite(ctx, change)
	require.ErrorIs(t, err, object.ErrClosed)
	res, err := a.sp.localWriteRetry(ctx, obj, typ, change)
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	assert.Contains(t, a.lastDataVersion(typ), types.DataVersionPair{TypeId: typ, ShortId: stamped})
	want := a.record(typ, ds, "r1", "title", "by")
	require.Len(t, want, 2)
	assert.NotEmpty(t, want[1], "the write stamps by the field its reload applied")
	c.pull(a, typ)
	c.settle(a, typ)
	assert.Equal(t, want, c.record(typ, ds, "r1", "title", "by"))
}

// A property write whose object is evicted between its load and its
// write is written on the reloaded one.
func TestPropertiesSet_RetriesOnAnEvictedObject(t *testing.T) {
	a := newDvDevice(t, "a")
	ctx := a.ctx
	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	propId, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
	require.NoError(t, err)
	objId, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)
	evicted, err := a.sp.store.Get(ctx, objId)
	require.NoError(t, err)
	a.atWriteGate(func() { a.sp.store.Drop(objId) })

	res, err := a.sp.Properties().Set(ctx, objId, typ, map[string]any{propId: "t"})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	live, err := a.sp.store.Get(ctx, objId)
	require.NoError(t, err)
	assert.NotSame(t, evicted, live)
	assert.Equal(t, "t", a.prop(objId, typ, propId))
}

// A type carries values of its own properties. Properties().Set on a
// type whose tree holds a property its row has not applied names that
// property: the stamp is resolved once the type is loaded.
func TestDataVersion_PropertiesSetNamesDefinitionsItsLoadApplied(t *testing.T) {
	devs := dvDevices(t, "a", "c")
	a, c := devs[0], devs[1]
	ctx := a.ctx
	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	c.pull(a, typ)
	propId, err := c.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
	require.NoError(t, err)
	declared := c.headShortId(typ)
	a.sp.store.Drop(typ)
	a.storeOnly(c, typ)

	res, err := a.sp.Properties().Set(ctx, typ, typ, map[string]any{propId: "t"})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	assert.Equal(t, pairsFor(typ, declared), a.lastDataVersion(typ))
	assert.Equal(t, "t", a.prop(typ, typ, propId))
	c.pull(a, typ)
	c.settle(a, typ)
	assert.Equal(t, "t", c.prop(typ, typ, propId))
}

// An upsert of several records names the fields of every record.
func TestDataVersion_UpsertNamesTheFieldsOfEveryRecord(t *testing.T) {
	devs := dvDevices(t, "a", "probe")
	a, probe := devs[0], devs[1]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	head := a.headShortId(typ)
	added := map[string]string{}
	for _, key := range []string{"one", "two", "last"} {
		_, err := a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: key, Kind: space.PropertyKindString})
		require.NoError(t, err)
		added[key] = a.headShortId(typ)
	}
	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)

	res, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: obj, Dataset: ds, Records: []space.UpsertRecord{
		{Id: "r1", Fields: map[string]any{"one": "1"}},
		{Id: "r2", Fields: map[string]any{"two": "2"}},
	}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	named, parked := probe.lastParked(a, obj)
	require.Equal(t, 2, parked, "the create and one change for both records")
	assert.ElementsMatch(t, pairsFor(typ, head, added["one"], added["two"], added["last"]), named)
}

// Two devices declare one field key while apart: a write of the field
// names both declarations, the one the compile folds away included.
func TestDataVersion_FieldDeclaredTwiceNamesBothDeclarations(t *testing.T) {
	devs := dvDevices(t, "a", "c", "probe")
	a, c, probe := devs[0], devs[1], devs[2]
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	head := a.headShortId(typ)
	c.pull(a, typ)
	declare := func(d *dvDevice, key string) string {
		_, err := d.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: key, Kind: space.PropertyKindString})
		require.NoError(t, err)
		return d.headShortId(typ)
	}
	byA, byC := declare(a, "note"), declare(c, "note")
	a.pull(c, typ)
	latest := declare(a, "last") // Neither declaration of note is the latest.
	obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
	require.NoError(t, err)

	res, err := a.sp.Modify(ctx, space.ModifyBatch{ObjectId: obj, Dataset: ds, Records: []space.RecordModify{{
		Id: "r1", Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "note", Value: "n"}},
	}}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	named, parked := probe.lastParked(a, obj)
	require.Equal(t, 2, parked)
	assert.ElementsMatch(t, pairsFor(typ, head, byA, byC, latest), named)
}

// A path below a property names the property.
func TestDataVersion_NestedPathNamesItsProperty(t *testing.T) {
	a := newDvDevice(t, "a")
	ctx := a.ctx
	typ, err := a.sp.Types().Create(ctx, space.TypeCreateParams{Name: "Task"})
	require.NoError(t, err)
	p1, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "One", Kind: space.PropertyKindObject})
	require.NoError(t, err)
	s1 := a.headShortId(typ)
	_, err = a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "Two", Kind: space.PropertyKindString})
	require.NoError(t, err)
	latest := a.headShortId(typ)

	arena := &anyenc.Arena{}
	dotted := arena.NewObject()
	dotted.Set(typ+"."+p1+".sub.leaf", arena.NewString("x"))
	for name, op := range map[string]crdt.Op{
		"a dotted payload key": {Type: crdt.OpSet, Payload: dotted},
		"an op path":           {Type: crdt.OpSet, Path: []string{typ, p1, "sub", "leaf"}, Payload: arena.NewString("x")},
	} {
		change := crdt.Change{Dataset: properties.Dataset, Records: []crdt.RecordChange{{Id: "o", Ops: []crdt.Op{op}}}}
		assert.ElementsMatch(t, pairsFor(typ, s1, latest), a.pairsOf(change), name)
	}
}

// A dataset write names no removal of a property.
func TestDataVersion_DatasetWriteNamesNoPropertyRemoval(t *testing.T) {
	a := newDvDevice(t, "a")
	ctx := a.ctx
	typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
	head := a.headShortId(typ)
	prop, err := a.sp.Types().AddProperty(ctx, typ, space.PropertyDraft{Name: "One", Kind: space.PropertyKindString})
	require.NoError(t, err)
	require.NoError(t, a.sp.Types().RemoveProperty(ctx, typ, prop))
	// The field recompiles the type.
	_, err = a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "one", Kind: space.PropertyKindString})
	require.NoError(t, err)

	compiled, ok := a.sp.store.RuntimeDataset(ds)
	require.True(t, ok)
	assert.Equal(t, []string{head}, compiled.ShortIds)
}

// Two devices declare one field key while apart, one of them as a
// stamp. Where the plain declaration wins, a device that holds only the
// stamped one would still derive the stamp: a write that does not name
// the field names both declarations and waits there for the winner.
func TestDataVersion_FieldDeclaredTwiceNamesAStampThatLost(t *testing.T) {
	devs := dvDevices(t, "a", "b", "c")
	a, b, c := devs[0], devs[1], devs[2]
	ctx := a.ctx
	for range maxRaceRounds {
		typ, ds, headId := logType(t, a, space.DatasetFieldDraft{Key: "title", Kind: space.PropertyKindString})
		b.pull(a, typ)
		c.pull(a, typ)
		_, err := a.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Stamp: space.StampCreator})
		require.NoError(t, err)
		b.pull(a, typ) // B holds the stamped declaration only.
		_, err = c.sp.Types().AddDatasetField(ctx, typ, headId, space.DatasetFieldDraft{Key: "by", Kind: space.PropertyKindString})
		require.NoError(t, err)
		plain := c.headShortId(typ)
		a.pull(c, typ)
		compiled, ok := a.sp.store.RuntimeDataset(ds)
		require.True(t, ok)
		by := slices.IndexFunc(compiled.Schema.Fields, func(f schema.Field) bool { return f.Id == "by" })
		require.GreaterOrEqual(t, by, 0)
		if compiled.Schema.Fields[by].Stamp != schema.StampNone {
			continue
		}

		obj, err := a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)
		res, err := a.sp.Upsert(ctx, space.UpsertBatch{ObjectId: obj, Dataset: ds, Records: []space.UpsertRecord{{
			Id: "r1", Fields: map[string]any{"title": "t"},
		}}})
		require.NoError(t, err)
		require.Empty(t, res.Rejections)
		want := a.record(obj, ds, "r1", "title", "by")
		require.Equal(t, []string{"t", ""}, want)

		b.pull(a, obj)
		rows := b.parkedRows(obj)
		require.Len(t, rows, 1)
		assert.Equal(t, pairsFor(typ, plain), rows[0].Pending)
		b.pull(c, typ)
		b.settle(a, obj, typ)
		assert.Equal(t, want, b.record(obj, ds, "r1", "title", "by"))
		return
	}
	require.Fail(t, "the plain declaration never won")
}
