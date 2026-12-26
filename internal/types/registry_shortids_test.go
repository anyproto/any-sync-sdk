package types_test

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
)

// defRow is one row of a type's definition collection: its id and the
// `_ver.id` of the change that wrote it.
type defRow struct{ typeId, id, verId string }

// insertShortId materialises one row in `<typeId>_shortIds` shaped the
// way the apply loop writes it: record id = shortId, with `_ver.id`
// carrying the triggering change's VersionId (the field LatestShortId
// sorts on).
func insertShortId(t *testing.T, ctx context.Context, db anystore.DB, row defRow) {
	t.Helper()
	coll, err := db.Collection(ctx, row.typeId+"_shortIds")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString(row.id))
	ver := a.NewObject()
	ver.Set("id", a.NewString(row.verId))
	doc.Set("_ver", ver)
	require.NoError(t, coll.UpsertOne(ctx, doc))
}

func TestLiveRegistry_KnownShortId(t *testing.T) {
	ctx := context.Background()

	t.Run("nil db: never known", func(t *testing.T) {
		r := types.NewLiveRegistry(nil, staticOverlay())
		known, err := r.KnownShortId(ctx, "typeT", "sA")
		require.NoError(t, err)
		assert.False(t, known)
	})

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	r := types.NewLiveRegistry(db, staticOverlay())

	t.Run("type with no shortIds collection: false, no error", func(t *testing.T) {
		known, err := r.KnownShortId(ctx, "neverWritten", "sA")
		require.NoError(t, err)
		assert.False(t, known)
	})

	insertShortId(t, ctx, db, defRow{"typeT", "sA", "v001"})

	t.Run("present shortId is known", func(t *testing.T) {
		known, err := r.KnownShortId(ctx, "typeT", "sA")
		require.NoError(t, err)
		assert.True(t, known)
	})

	t.Run("absent shortId on an existing type is not known", func(t *testing.T) {
		known, err := r.KnownShortId(ctx, "typeT", "sZ")
		require.NoError(t, err)
		assert.False(t, known)
	})
}

func TestLiveRegistry_LatestShortId(t *testing.T) {
	ctx := context.Background()

	t.Run("nil db: empty", func(t *testing.T) {
		r := types.NewLiveRegistry(nil, staticOverlay())
		got, err := r.LatestShortId(ctx, "typeT")
		require.NoError(t, err)
		assert.Equal(t, "", got)
	})

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	r := types.NewLiveRegistry(db, staticOverlay())

	t.Run("type with no important change: empty", func(t *testing.T) {
		got, err := r.LatestShortId(ctx, "neverWritten")
		require.NoError(t, err)
		assert.Equal(t, "", got)
	})

	t.Run("single row", func(t *testing.T) {
		insertShortId(t, ctx, db, defRow{"typeOne", "only", "v001"})
		got, err := r.LatestShortId(ctx, "typeOne")
		require.NoError(t, err)
		assert.Equal(t, "only", got)
	})

	t.Run("returns shortId of the greatest _ver.id, not insertion order", func(t *testing.T) {
		// Insert out of version order; latest by _ver.id is v003 → "sB".
		insertShortId(t, ctx, db, defRow{"typeT", "sA", "v001"})
		insertShortId(t, ctx, db, defRow{"typeT", "sB", "v003"})
		insertShortId(t, ctx, db, defRow{"typeT", "sC", "v002"})
		got, err := r.LatestShortId(ctx, "typeT")
		require.NoError(t, err)
		assert.Equal(t, "sB", got)
	})
}

// countingDB records the collections opened through it.
type countingDB struct {
	anystore.DB
	opened []string
}

func (d *countingDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	d.opened = append(d.opened, name)
	return d.DB.OpenCollection(ctx, name)
}

// insertProperty materialises one property record with the `_ver.id`
// of the change that created it.
func insertProperty(t *testing.T, ctx context.Context, db anystore.DB, row defRow) {
	t.Helper()
	coll, err := db.Collection(ctx, row.typeId+"_properties")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString(row.id))
	doc.Set("kind", a.NewString("string"))
	ver := a.NewObject()
	ver.Set("id", a.NewString(row.verId))
	doc.Set("_ver", ver)
	require.NoError(t, coll.UpsertOne(ctx, doc))
}

func TestLiveRegistry_KnownShortIds(t *testing.T) {
	ctx := context.Background()
	ids := []string{"sA", "sZ", "sC"}

	t.Run("nil db: none known", func(t *testing.T) {
		missing, err := types.NewLiveRegistry(nil, staticOverlay()).KnownShortIds(ctx, "typeT", ids)
		require.NoError(t, err)
		assert.Equal(t, ids, missing)
	})

	inner, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })
	db := &countingDB{DB: inner}
	r := types.NewLiveRegistry(db, staticOverlay())
	for i, id := range []string{"sA", "sB", "sC", "sD"} {
		insertShortId(t, ctx, inner, defRow{"typeT", id, "v00" + string(rune('1'+i))})
	}
	known := func(t *testing.T, typeId string, shortIds ...string) []string {
		t.Helper()
		db.opened = nil
		missing, err := r.KnownShortIds(ctx, typeId, shortIds)
		require.NoError(t, err)
		return missing
	}

	t.Run("no ids: nothing read", func(t *testing.T) {
		assert.Empty(t, known(t, "typeT"))
		assert.Empty(t, db.opened)
	})
	t.Run("the unknown ids come back, in the order given", func(t *testing.T) {
		assert.Equal(t, []string{"sZ", "sY"}, known(t, "typeT", "sA", "sZ", "sC", "sY", "sD"))
		assert.Equal(t, []string{"typeT_shortIds"}, db.opened, "one open for all the ids")
	})
	t.Run("all known: nil", func(t *testing.T) {
		assert.Nil(t, known(t, "typeT", "sD", "sA", "sB"))
		assert.Equal(t, []string{"typeT_shortIds"}, db.opened)
	})
	t.Run("an id given twice", func(t *testing.T) {
		assert.Nil(t, known(t, "typeT", "sA", "sA"))
		assert.Equal(t, []string{"sZ", "sZ"}, known(t, "typeT", "sZ", "sA", "sZ"))
	})
	t.Run("one id", func(t *testing.T) {
		assert.Nil(t, known(t, "typeT", "sB"))
		assert.Equal(t, []string{"sZ"}, known(t, "typeT", "sZ"))
		assert.Equal(t, []string{"typeT_shortIds"}, db.opened)
	})
	t.Run("type with no shortIds collection: none known", func(t *testing.T) {
		assert.Equal(t, ids, known(t, "neverWritten", ids...))
	})
	t.Run("static type: none known, nothing opened", func(t *testing.T) {
		assert.Equal(t, ids, known(t, "any", ids...))
		assert.Equal(t, []string{"sA"}, known(t, "editor", "sA"))
		assert.Empty(t, db.opened)
	})
	t.Run("a failed read knows nothing", func(t *testing.T) {
		failing := types.NewLiveRegistry(&closingDB{DB: inner, closes: 100}, nil)
		missing, err := failing.KnownShortIds(ctx, "typeT", ids)
		require.Error(t, err)
		assert.Equal(t, ids, missing)
	})
	t.Run("no owner: none known, nothing opened", func(t *testing.T) {
		assert.Equal(t, ids, known(t, "", ids...))
		assert.Empty(t, db.opened)
	})
	t.Run("the result is a slice of its own", func(t *testing.T) {
		failing := types.NewLiveRegistry(&closingDB{DB: inner, closes: 100}, nil)
		for name, lookup := range map[string]func(in []string) []string{
			"static type":   func(in []string) []string { return known(t, "any", in...) },
			"no collection": func(in []string) []string { return known(t, "neverWritten", in...) },
			"some unknown":  func(in []string) []string { return known(t, "typeT", in...) },
			"failed read": func(in []string) []string {
				missing, err := failing.KnownShortIds(ctx, "typeT", in)
				require.Error(t, err)
				return missing
			},
		} {
			in := []string{"sY", "sZ"}
			missing := lookup(in)
			in[0], in[1] = "reused", "reused"
			assert.Equal(t, []string{"sY", "sZ"}, missing, name)
		}
	})
}

// A static type's definitions are compiled in: no lookup opens a
// collection for it.
func TestLiveRegistry_StaticTypeHasNoShortIds(t *testing.T) {
	ctx := context.Background()
	inner, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })
	// Rows a static type cannot have: a lookup that read them would see them.
	insertShortId(t, ctx, inner, defRow{"any", "sA", "v001"})
	insertProperty(t, ctx, inner, defRow{"any", "name", "v001"})
	db := &countingDB{DB: inner}
	r := types.NewLiveRegistry(db, staticOverlay())

	known, err := r.KnownShortId(ctx, "any", "sA")
	require.NoError(t, err)
	assert.False(t, known)
	latest, err := r.LatestShortId(ctx, "any")
	require.NoError(t, err)
	assert.Empty(t, latest)
	written, err := r.WriteShortIds(ctx, "any", []string{"name"})
	require.NoError(t, err)
	assert.Empty(t, written)
	assert.Empty(t, db.opened)
}

func TestLiveRegistry_WriteShortIds(t *testing.T) {
	ctx := context.Background()

	t.Run("nil db: none", func(t *testing.T) {
		got, err := types.NewLiveRegistry(nil, nil).WriteShortIds(ctx, "typeT", []string{"p1"})
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	inner, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })
	db := &countingDB{DB: inner}
	r := types.NewLiveRegistry(db, staticOverlay())
	// One change (v001, shortId sA) created p1 and p2: its row names p1
	// only. Later changes created p3, p4 and p5.
	insertShortId(t, ctx, inner, defRow{"typeT", "sA", "v001"})
	insertShortId(t, ctx, inner, defRow{"typeT", "sC", "v003"})
	insertShortId(t, ctx, inner, defRow{"typeT", "sD", "v004"})
	insertShortId(t, ctx, inner, defRow{"typeT", "sE", "v005"})
	insertProperty(t, ctx, inner, defRow{"typeT", "p1", "v001"})
	insertProperty(t, ctx, inner, defRow{"typeT", "p2", "v001"})
	insertProperty(t, ctx, inner, defRow{"typeT", "p3", "v003"})
	insertProperty(t, ctx, inner, defRow{"typeT", "p4", "v004"})
	insertProperty(t, ctx, inner, defRow{"typeT", "p5", "v005"})
	// A record whose creating version projected no shortIds row.
	insertProperty(t, ctx, inner, defRow{"typeT", "pOrphan", "v002"})
	written := func(t *testing.T, typeId string, propIds ...string) []string {
		t.Helper()
		db.opened = nil
		got, err := r.WriteShortIds(ctx, typeId, propIds)
		require.NoError(t, err)
		return got
	}

	t.Run("no property written: the latest, one read", func(t *testing.T) {
		assert.Equal(t, []string{"sE"}, written(t, "typeT"))
		assert.Equal(t, []string{"typeT_shortIds"}, db.opened)
	})
	t.Run("the latest and each property's creating shortId, two reads", func(t *testing.T) {
		assert.ElementsMatch(t, []string{"sE", "sA", "sC"}, written(t, "typeT", "p3", "p1"))
		assert.Equal(t, []string{"typeT_properties", "typeT_shortIds"}, db.opened)
	})
	t.Run("a property its change's row does not name", func(t *testing.T) {
		assert.ElementsMatch(t, []string{"sE", "sA"}, written(t, "typeT", "p2"))
	})
	t.Run("properties of one change name it once", func(t *testing.T) {
		assert.ElementsMatch(t, []string{"sE", "sA"}, written(t, "typeT", "p1", "p2"))
	})
	t.Run("a property with no definition, or no row, adds nothing", func(t *testing.T) {
		assert.ElementsMatch(t, []string{"sE", "sD"}, written(t, "typeT", "pUnknown", "pOrphan", "p4"))
	})
	t.Run("a property the latest change created names it once", func(t *testing.T) {
		assert.Equal(t, []string{"sE"}, written(t, "typeT", "p5"))
		assert.ElementsMatch(t, []string{"sE", "sA"}, written(t, "typeT", "p5", "p1"))
	})
	t.Run("type with no collections: none", func(t *testing.T) {
		assert.Empty(t, written(t, "neverWritten", "p1"))
	})
	t.Run("no owner: none, nothing opened", func(t *testing.T) {
		assert.Empty(t, written(t, "", "p1"))
		assert.Empty(t, db.opened)
	})
}

// closingDB closes the next handles it opens, as another holder of the
// shared handle does; duringOpen closes them before the open returns,
// and only names the one collection it closes.
type closingDB struct {
	anystore.DB
	only       string
	closes     int
	duringOpen bool
}

func (d *closingDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	coll, err := d.DB.OpenCollection(ctx, name)
	if err == nil && d.closes > 0 && (d.only == "" || d.only == name) {
		d.closes--
		if err = coll.Close(); err == nil && d.duringOpen {
			return nil, anystore.ErrCollectionClosedDuringOpen
		}
	}
	return coll, err
}

// A handle closed under a lookup is reopened; one that keeps closing is an
// error, not an absent id.
func TestLiveRegistry_ReopensAClosedCollection(t *testing.T) {
	ctx := context.Background()
	inner, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inner.Close() })
	insertShortId(t, ctx, inner, defRow{"typeT", "sA", "v001"})
	insertShortId(t, ctx, inner, defRow{"typeT", "sB", "v002"})
	props, err := inner.Collection(ctx, "typeT_properties")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	def := a.NewObject()
	def.Set("id", a.NewString("p1"))
	def.Set("kind", a.NewString("string"))
	ver := a.NewObject()
	ver.Set("id", a.NewString("v001"))
	def.Set("_ver", ver)
	require.NoError(t, props.UpsertOne(ctx, def))
	part := a.NewObject()
	part.Set("id", a.NewString("d1"))
	part.Set("def", a.NewString("part"))
	part.Set("key", a.NewString("main"))
	defs, err := inner.Collection(ctx, "typeT_datasets")
	require.NoError(t, err)
	require.NoError(t, defs.UpsertOne(ctx, part))

	for _, duringOpen := range []bool{false, true} {
		db := &closingDB{DB: inner, duringOpen: duringOpen}
		r := types.NewLiveRegistry(db, nil)

		db.closes = 2
		known, err := r.KnownShortId(ctx, "typeT", "sA")
		require.NoError(t, err)
		assert.True(t, known)
		db.closes = 2
		latest, err := r.LatestShortId(ctx, "typeT")
		require.NoError(t, err)
		assert.Equal(t, "sB", latest)
		db.closes = 2
		missing, err := r.KnownShortIds(ctx, "typeT", []string{"sA", "sZ", "sB"})
		require.NoError(t, err)
		assert.Equal(t, []string{"sZ"}, missing)
		var written []string
		for _, read := range []string{"typeT_properties", "typeT_shortIds"} {
			db.only, db.closes = read, 2
			written, err = r.WriteShortIds(ctx, "typeT", []string{"p1"})
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{"sB", "sA"}, written, read)
			assert.Zero(t, db.closes, read)
		}
		db.only, db.closes = "", 2
		kind, ok := r.LookupKind("typeT", "p1")
		assert.True(t, ok)
		assert.Equal(t, schema.KindString, kind)
		db.closes = 2
		all, ok := r.PropsOf("typeT")
		assert.True(t, ok)
		assert.Len(t, all, 1)
		db.closes = 2
		assert.True(t, r.TypeKnown("typeT"))
		db.closes = 2
		ct, err := types.CompileTypeParts(ctx, db, "typeT", nil)
		require.NoError(t, err)
		assert.Len(t, ct.Parts, 1)
		db.closes = 2
		parts, err := types.PartIds(ctx, db, "typeT", "main")
		require.NoError(t, err)
		assert.Equal(t, []string{"d1"}, parts)

		db.closes = 100
		_, err = r.KnownShortId(ctx, "typeT", "sA")
		assert.Error(t, err)
		_, err = r.LatestShortId(ctx, "typeT")
		assert.Error(t, err)
		missing, err = r.KnownShortIds(ctx, "typeT", []string{"sA", "sB"})
		require.Error(t, err)
		assert.Equal(t, []string{"sA", "sB"}, missing, "a failed lookup knows none")
		for _, read := range []string{"typeT_properties", "typeT_shortIds"} {
			db.only, db.closes = read, 100
			written, err = r.WriteShortIds(ctx, "typeT", []string{"p1"})
			require.Error(t, err, read)
			assert.Empty(t, written, read)
		}
		db.only, db.closes = "", 100
		_, err = types.CompileTypeParts(ctx, db, "typeT", nil)
		assert.Error(t, err)

		ended, cancel := context.WithCancel(ctx)
		cancel()
		db.closes = 100
		_, err = r.KnownShortId(ended, "typeT", "sA")
		assert.Error(t, err)
		assert.GreaterOrEqual(t, db.closes, 99, "an ended context stops the retries")
	}
}

// A module-served dataset names its heads like a records one: a peer
// without the declaration has no such dataset.
func TestCompileTypeParts_ModuleDatasetNamesItsHeads(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	insertShortId(t, ctx, db, defRow{"typeT", "sPart", "v001"})
	insertShortId(t, ctx, db, defRow{"typeT", "sHead", "v002"})
	insertShortId(t, ctx, db, defRow{"typeT", "sTwin", "v003"})
	defs, err := db.Collection(ctx, "typeT_datasets")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	insert := func(row defRow, fields map[string]string) {
		doc := a.NewObject()
		doc.Set("id", a.NewString(row.id))
		ver := a.NewObject()
		ver.Set("id", a.NewString(row.verId))
		doc.Set("_ver", ver)
		for k, v := range fields {
			doc.Set(k, a.NewString(v))
		}
		require.NoError(t, defs.UpsertOne(ctx, doc))
	}
	insert(defRow{id: "p", verId: "v001"}, map[string]string{"def": "part", "key": "main"})
	insert(defRow{id: "h1", verId: "v002"}, map[string]string{"def": "dataset", "key": "notes", "part": "p", "module": "plain"})
	insert(defRow{id: "h2", verId: "v003"}, map[string]string{"def": "dataset", "key": "notes", "part": "p", "module": "plain"})

	ct, err := types.CompileTypeParts(ctx, db, "typeT", types.NewModules(types.ModuleInfo{Name: "plain"}))

	require.NoError(t, err)
	require.Len(t, ct.Datasets, 1)
	assert.Equal(t, "plain", ct.Datasets[0].Module)
	assert.Equal(t, []string{"sHead", "sTwin"}, ct.Datasets[0].ShortIds)
	assert.Empty(t, ct.Datasets[0].FieldShortIds)
}
