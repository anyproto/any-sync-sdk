package spaceimpl

import (
	"context"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/internal/types"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
	"github.com/anyproto/any-sync-sdk/space"
)

func commentsDraft() space.PartDraft {
	return space.PartDraft{Key: "comments", Name: "Comments", Datasets: []space.DatasetDraft{{
		Key: "comments", IdRule: space.IdUser,
		Fields: []space.DatasetFieldDraft{
			{Key: "text", Kind: space.PropertyKindString, Required: true},
			{Key: "rank", Kind: space.PropertyKindString, MutableBy: space.MutableByAnyone},
		},
		Indexes: []space.IndexDraft{{Key: "by_rank", Fields: []string{"rank"}}},
	}}}
}

func partKeysOf(ctx context.Context, t *testing.T, s *spaceImpl, root string) []string {
	t.Helper()
	parts, err := s.Types().Parts(ctx, root)
	require.NoError(t, err)
	keys := make([]string, 0, len(parts))
	for _, p := range parts {
		keys = append(keys, p.Key)
	}
	slices.Sort(keys)
	return keys
}

func partOf(ctx context.Context, t *testing.T, s *spaceImpl, root, key string) space.PartDef {
	t.Helper()
	parts, err := s.Types().Parts(ctx, root)
	require.NoError(t, err)
	i := slices.IndexFunc(parts, func(p space.PartDef) bool { return p.Key == key })
	require.GreaterOrEqual(t, i, 0, "part %q", key)
	return parts[i]
}

// A part a bundle request gains after the install is declared on adopt,
// once. A part the root holds under its key, hid or removed, and one
// whose dataset sits under another part, are left as they are.
func TestEnsure_DeclaresGainedPart(t *testing.T) {
	ctx := context.Background()
	s, _ := newOfflineSpace(t)
	request := func(id string, parts ...space.PartDraft) space.EnsureBundleRequest {
		return space.EnsureBundleRequest{Id: id, Name: id, XKey: id[:len(id)-3], Parts: parts}
	}
	install := func(id string) string {
		t.Helper()
		b, installed, err := s.Bundles().Ensure(ctx, request(id, entriesPart()...))
		require.NoError(t, err)
		require.True(t, installed)
		return b.RootId
	}
	gain := func(id string) {
		t.Helper()
		_, installed, err := s.Bundles().Ensure(ctx, request(id, entriesPart()[0], commentsDraft()))
		require.NoError(t, err)
		require.False(t, installed)
	}

	derived := func(root, key string) string {
		t.Helper()
		id, err := defIds{rootId: root}.part(key)
		require.NoError(t, err)
		return id
	}

	root := install("notes/v1")
	require.Equal(t, []string{"entries"}, partKeysOf(ctx, t, s, root))
	assert.Equal(t, derived(root, "entries"), partOf(ctx, t, s, root, "entries").Id)
	gain("notes/v1")
	require.Equal(t, []string{"comments", "entries"}, partKeysOf(ctx, t, s, root))
	comments := partOf(ctx, t, s, root, "comments")
	assert.Equal(t, derived(root, "comments"), comments.Id)
	require.Len(t, comments.Datasets, 1)
	assert.False(t, comments.Datasets[0].Invalid)
	assert.Len(t, comments.Datasets[0].Fields, 2)
	assert.Len(t, comments.Datasets[0].Indexes, 1)

	require.NoError(t, s.Types().PatchPart(ctx, root, comments.Id, space.DatasetDefPatch{Set: map[string]any{"hidden": true}}))
	gain("notes/v1")
	hidden := partOf(ctx, t, s, root, "comments")
	assert.Equal(t, comments.Id, hidden.Id)
	assert.True(t, hidden.Hidden)

	require.NoError(t, s.Types().RemovePart(ctx, root, comments.Id))
	gain("notes/v1")
	assert.Equal(t, []string{"entries"}, partKeysOf(ctx, t, s, root), "a removed part stays removed")

	// The key under a part the space added.
	keyed := install("keyed/v1")
	own, err := s.Types().AddPart(ctx, keyed, space.PartDraft{Key: "comments", Name: "Ours"})
	require.NoError(t, err)
	gain("keyed/v1")
	mine := partOf(ctx, t, s, keyed, "comments")
	assert.Equal(t, own, mine.Id)
	assert.Equal(t, "Ours", mine.Name)
	assert.Empty(t, mine.Datasets)

	// The dataset under another part.
	elsewhere := install("elsewhere/v1")
	_, err = s.Types().AddPart(ctx, elsewhere, space.PartDraft{Key: "talk", Datasets: commentsDraft().Datasets})
	require.NoError(t, err)
	gain("elsewhere/v1")
	assert.Equal(t, []string{"entries", "talk"}, partKeysOf(ctx, t, s, elsewhere))
	assert.False(t, partOf(ctx, t, s, elsewhere, "talk").Datasets[0].Invalid)

	// A part removed under a random id leaves a tombstone without its
	// key: the request's part is declared once more, and a removal of
	// that one holds.
	legacy := install("legacy/v1")
	random, err := s.Types().AddPart(ctx, legacy, commentsDraft())
	require.NoError(t, err)
	require.NoError(t, s.Types().RemovePart(ctx, legacy, random))
	gain("legacy/v1")
	again := partOf(ctx, t, s, legacy, "comments")
	assert.NotEqual(t, random, again.Id)
	require.NoError(t, s.Types().RemovePart(ctx, legacy, again.Id))
	gain("legacy/v1")
	assert.Equal(t, []string{"entries"}, partKeysOf(ctx, t, s, legacy))
}

// compileBothOrders applies two devices' declarations of one part to
// two replicas, in opposite orders, and returns each replica's compiled
// type.
func compileBothOrders(t *testing.T, a, b *space.PartDraft) (ab, ba *types.CompiledType) {
	t.Helper()
	ctx := context.Background()
	const root = "root"
	modules := types.NewModules()
	change := func(version crdt.VersionId, draft *space.PartDraft) crdt.Change {
		for i := range draft.Datasets {
			_, err := normalizeDatasetDraft(modules, root, &draft.Datasets[i])
			require.NoError(t, err)
		}
		_, recs, err := defIds{rootId: root}.partRecords(&anyenc.Arena{}, modules, draft)
		require.NoError(t, err)
		return crdt.Change{
			ObjectId: root, Dataset: typetype.DatasetDefs, ChangeId: "change-" + string(version),
			VersionId: version, DataVersion: typetype.DatasetDefsHandlerVersion, Records: recs,
		}
	}
	apply := func(changes ...crdt.Change) *types.CompiledType {
		db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "defs.db"), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		ctrl, err := crdt.NewController(ctx, root, db,
			crdt.HandlerReg{Name: typetype.DatasetDefs, Handler: typetype.DatasetDefsHandler{}, Schema: schema.Dataset{Dynamic: true}},
			crdt.HandlerReg{Name: typetype.ShortIdsDataset, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}},
		)
		require.NoError(t, err)
		for _, ch := range changes {
			require.NoError(t, ctrl.ApplyChange(ctx, ch))
		}
		ct, err := types.CompileTypeParts(ctx, db, root, modules)
		require.NoError(t, err)
		require.NotNil(t, ct)
		return ct
	}
	first, second := change("v1", a), change("v2", b)
	return apply(first, second), apply(second, first)
}

// Two devices declaring one bundle part while apart converge whatever
// the delivery order. The same declaration is one set of records; a
// declaration that differs is a second head, folded as any concurrent
// declaration is: a pinned disagreement is invalid on every replica,
// and a field only one device declares is additive.
func TestDefIds_ConcurrentDeclarations(t *testing.T) {
	draft := func(edit func(*space.DatasetDraft)) *space.PartDraft {
		d := commentsDraft()
		if edit != nil {
			edit(&d.Datasets[0])
		}
		return &d
	}
	fieldOf := func(t *testing.T, ct *types.CompiledType, key string) schema.Field {
		t.Helper()
		require.Len(t, ct.Datasets, 1)
		fields := ct.Datasets[0].Schema.Fields
		i := slices.IndexFunc(fields, func(f schema.Field) bool { return f.Id == key })
		require.GreaterOrEqual(t, i, 0, "field %q", key)
		return fields[i]
	}

	t.Run("same declaration", func(t *testing.T) {
		ab, ba := compileBothOrders(t, draft(nil), draft(nil))
		require.Equal(t, ab, ba)
		require.Len(t, ab.Parts, 1)
		require.Len(t, ab.Datasets, 1)
		assert.False(t, ab.Datasets[0].Invalid)
		assert.Len(t, ab.Datasets[0].Indexes, 1)
		for _, key := range []string{"text", "rank"} {
			assert.False(t, fieldOf(t, ab, key).Additive, key)
		}
		assert.True(t, fieldOf(t, ab, "text").Required)
	})

	t.Run("pinned disagreement", func(t *testing.T) {
		ab, ba := compileBothOrders(t, draft(nil), draft(func(d *space.DatasetDraft) { d.Dynamic = true }))
		require.Equal(t, ab, ba)
		require.Len(t, ab.Parts, 1)
		require.Len(t, ab.Datasets, 1)
		assert.True(t, ab.Datasets[0].Invalid)
	})

	t.Run("field kind disagreement", func(t *testing.T) {
		ab, ba := compileBothOrders(t, draft(nil), draft(func(d *space.DatasetDraft) { d.Fields[1].Kind = space.PropertyKindNumber }))
		require.Equal(t, ab, ba)
		assert.True(t, fieldOf(t, ab, "rank").Additive)
	})

	for name, order := range map[string]bool{"extra field first": true, "extra field second": false} {
		t.Run(name, func(t *testing.T) {
			extra := draft(func(d *space.DatasetDraft) {
				d.Fields = append(d.Fields, space.DatasetFieldDraft{Key: "extra", Kind: space.PropertyKindString, Required: true})
			})
			a, b := extra, draft(nil)
			if !order {
				a, b = b, a
			}
			ab, ba := compileBothOrders(t, a, b)
			require.Equal(t, ab, ba)
			assert.False(t, ab.Datasets[0].Invalid)
			f := fieldOf(t, ab, "extra")
			assert.True(t, f.Additive)
			assert.False(t, f.Required)
			assert.False(t, fieldOf(t, ab, "text").Additive)
		})
	}
}

// writeHookDB calls before ahead of every write transaction.
type writeHookDB struct {
	anystore.DB
	before atomic.Pointer[func()]
}

func (d *writeHookDB) WriteTx(ctx context.Context) (anystore.WriteTx, error) {
	if fn := d.before.Load(); fn != nil {
		(*fn)()
	}
	return d.DB.WriteTx(ctx)
}

// A copy and a property write of an object land while the rebuild of
// their type has wiped its definitions: both read the definitions the type
// held before the wipe.
func TestObjects_CopyAndSetDuringARebuildOfTheirType(t *testing.T) {
	e := newLifecycleEnv(t, "write-in-rebuild")
	db := &writeHookDB{DB: e.s.db}
	e.s.db = db
	id := e.addSpace(t, techspace.SpaceIndexRecord{})
	sp, a := e.load(t, id)
	typeId, objId := seedObject(t, e.ctx, sp)
	propId, err := sp.Types().AddProperty(e.ctx, typeId, space.PropertyDraft{Name: "Title", Kind: space.PropertyKindString})
	require.NoError(t, err)
	_, err = sp.Properties().Set(e.ctx, objId, typeId, map[string]any{propId: "first"})
	require.NoError(t, err)

	require.NoError(t, crdt.MarkSnapshotRowsStale(e.ctx, e.s.db, id, []string{typeId}))
	a.store.Drop(typeId)
	var (
		fired           atomic.Bool
		copyId          string
		copyErr, setErr error
	)
	atWipe := func() {
		// The type's own collections are wiped.
		if props, _ := sp.Types().Properties(e.ctx, typeId); len(props) > 0 || !fired.CompareAndSwap(false, true) {
			return
		}
		copyId, copyErr = sp.Objects().Create(e.ctx, space.CreateObjectOpts{From: objId})
		_, setErr = sp.Properties().Set(e.ctx, objId, typeId, map[string]any{propId: "second"})
	}
	db.before.Store(&atWipe)
	_, err = a.store.Get(e.ctx, typeId)
	db.before.Store(nil)
	require.NoError(t, err)
	require.True(t, fired.Load(), "the type was rebuilt")
	require.NoError(t, copyErr)
	require.NoError(t, setErr)

	row, err := sp.Objects().Get(e.ctx, copyId)
	require.NoError(t, err)
	assert.Equal(t, "first", row.GetString(typeId, propId))
	row, err = sp.Objects().Get(e.ctx, objId)
	require.NoError(t, err)
	assert.Equal(t, "second", row.GetString(typeId, propId))
	props, err := sp.Types().Properties(e.ctx, typeId)
	require.NoError(t, err)
	assert.Len(t, props, 1)
}

// RemovePart and RemoveDataset name every duplicate of what they remove in
// the delete they write. They read the duplicates from the type's
// collections, so they wait for a rebuild of the type that has wiped them.
func TestRemovePartAndDataset_WaitForARebuildOfTheType(t *testing.T) {
	for name, remove := range map[string]func(ctx context.Context, sp space.Space, typeId string, part space.PartDef) error{
		"part": func(ctx context.Context, sp space.Space, typeId string, part space.PartDef) error {
			return sp.Types().RemovePart(ctx, typeId, part.Id)
		},
		"dataset": func(ctx context.Context, sp space.Space, typeId string, part space.PartDef) error {
			return sp.Types().RemoveDataset(ctx, typeId, part.Datasets[0].Id)
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLifecycleEnv(t, "remove-"+name)
			db := &writeHookDB{DB: e.s.db}
			e.s.db = db
			id := e.addSpace(t, techspace.SpaceIndexRecord{})
			sp, a := e.load(t, id)
			typeId, _ := seedObject(t, e.ctx, sp)
			_, err := sp.Types().AddPart(e.ctx, typeId, commentsDraft())
			require.NoError(t, err)
			// Another device declared the same part concurrently.
			draft := commentsDraft()
			_, err = normalizeDatasetDraft(a.store.Modules(), typeId, &draft.Datasets[0])
			require.NoError(t, err)
			_, recs, err := defIds{}.partRecords(&anyenc.Arena{}, a.store.Modules(), &draft)
			require.NoError(t, err)
			res, err := sp.types.writeDatasetDefs(e.ctx, typeId, recs...)
			require.NoError(t, err)
			require.Empty(t, res.Rejections)
			heads := func() []string {
				ids, err := a.store.DatasetHeadIds(e.ctx, typeId, "comments")
				assert.NoError(t, err)
				return ids
			}
			require.Len(t, heads(), 2)
			part := partOf(e.ctx, t, sp, typeId, "comments")

			require.NoError(t, crdt.MarkSnapshotRowsStale(e.ctx, e.s.db, id, []string{typeId}))
			a.store.Drop(typeId)
			removed, started := make(chan error, 1), make(chan struct{})
			var fired, early atomic.Bool
			atWipe := func() {
				if len(heads()) > 0 || !fired.CompareAndSwap(false, true) {
					return
				}
				go func() {
					close(started)
					removed <- remove(e.ctx, sp, typeId, part)
				}()
				<-started
				// An absence: a removal that reads the wiped collections
				// ends within milliseconds, one that waits for the type
				// cannot end before this hook returns.
				select {
				case rerr := <-removed:
					early.Store(true)
					removed <- rerr
				case <-time.After(50 * time.Millisecond):
				}
			}
			db.before.Store(&atWipe)
			_, err = a.store.Get(e.ctx, typeId)
			db.before.Store(nil)
			var removeErr error
			if fired.Load() {
				removeErr = <-removed
			}
			require.NoError(t, err)
			require.True(t, fired.Load(), "the type was rebuilt")
			assert.False(t, early.Load(), "the removal waits for the rebuild")
			require.NoError(t, removeErr)
			assert.Empty(t, heads(), "no duplicate of the dataset is left")
		})
	}
}
