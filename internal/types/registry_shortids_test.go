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

// insertShortId materialises one row in `<typeId>_shortIds` shaped the
// way the apply loop writes it: record id = shortId, with `_ver.id`
// carrying the triggering change's VersionId (the field LatestShortId
// sorts on).
func insertShortId(t *testing.T, ctx context.Context, db anystore.DB, typeId, shortId, verId string) {
	t.Helper()
	coll, err := db.Collection(ctx, typeId+"_shortIds")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString(shortId))
	ver := a.NewObject()
	ver.Set("id", a.NewString(verId))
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

	insertShortId(t, ctx, db, "typeT", "sA", "v001")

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
		insertShortId(t, ctx, db, "typeOne", "only", "v001")
		got, err := r.LatestShortId(ctx, "typeOne")
		require.NoError(t, err)
		assert.Equal(t, "only", got)
	})

	t.Run("returns shortId of the greatest _ver.id, not insertion order", func(t *testing.T) {
		// Insert out of version order; latest by _ver.id is v003 → "sB".
		insertShortId(t, ctx, db, "typeT", "sA", "v001")
		insertShortId(t, ctx, db, "typeT", "sB", "v003")
		insertShortId(t, ctx, db, "typeT", "sC", "v002")
		got, err := r.LatestShortId(ctx, "typeT")
		require.NoError(t, err)
		assert.Equal(t, "sB", got)
	})
}

// closingDB closes the next handles it opens, as another holder of the
// shared handle does; duringOpen closes them before the open returns.
type closingDB struct {
	anystore.DB
	closes     int
	duringOpen bool
}

func (d *closingDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	coll, err := d.DB.OpenCollection(ctx, name)
	if err == nil && d.closes > 0 {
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
	insertShortId(t, ctx, inner, "typeT", "sA", "v001")
	props, err := inner.Collection(ctx, "typeT_properties")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	def := a.NewObject()
	def.Set("id", a.NewString("p1"))
	def.Set("kind", a.NewString("string"))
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
		assert.Equal(t, "sA", latest)
		db.closes = 2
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
