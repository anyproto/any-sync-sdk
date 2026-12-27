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

func staticOverlay() map[string]map[string]types.PropInfo {
	return map[string]map[string]types.PropInfo{
		"any": {
			"name":        {Id: "name", Name: "Name", Kind: schema.KindString},
			"collections": {Id: "collections", Name: "Collections", Kind: schema.KindArray},
		},
		// A registered type that owns only datasets: known, zero props.
		"editor": {},
	}
}

func TestLiveRegistry_StaticOverlayResolves(t *testing.T) {
	r := types.NewLiveRegistry(nil, staticOverlay()) // nil db: overlay-only

	k, ok := r.LookupKind("any", "name")
	require.True(t, ok)
	assert.Equal(t, schema.KindString, k)

	_, ok = r.LookupKind("any", "ghost")
	assert.False(t, ok, "unknown prop of a known type")

	assert.True(t, r.TypeKnown("any"))
	assert.True(t, r.TypeKnown("editor"), "registered type with zero props is still known")
	assert.False(t, r.TypeKnown("user"), "no overlay entry, nil db")

	props, ok := r.PropsOf("any")
	require.True(t, ok)
	assert.Len(t, props, 2)

	props, ok = r.PropsOf("editor")
	require.True(t, ok)
	assert.Empty(t, props)

	_, ok = r.PropsOf("user")
	assert.False(t, ok)
}

func TestLiveRegistry_UserTypeFallbackToDefs(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Materialise a user type's `<typeId>_properties` defs collection,
	// the same shape typetype.PropertyHandler writes.
	const userType = "userT"
	coll, err := db.Collection(ctx, userType+"_properties")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("name", a.NewString("Score"))
	doc.Set("kind", a.NewString("number"))
	require.NoError(t, coll.Insert(ctx, doc))

	r := types.NewLiveRegistry(db, staticOverlay())

	// Built-in still resolves from the overlay.
	k, ok := r.LookupKind("any", "name")
	require.True(t, ok)
	assert.Equal(t, schema.KindString, k)

	// User type resolves from the defs collection.
	k, ok = r.LookupKind(userType, "p1")
	require.True(t, ok)
	assert.Equal(t, schema.KindNumber, k)

	_, ok = r.LookupKind(userType, "missing")
	assert.False(t, ok)

	assert.True(t, r.TypeKnown(userType))
	assert.False(t, r.TypeKnown("neverWritten"))

	props, ok := r.PropsOf(userType)
	require.True(t, ok)
	require.Len(t, props, 1)
	assert.Equal(t, "p1", props[0].Id)
	assert.Equal(t, "Score", props[0].Name)
	assert.Equal(t, schema.KindNumber, props[0].Kind)
}

// insertPropDef writes one property definition row with its creation version.
func insertPropDef(t *testing.T, ctx context.Context, db anystore.DB, typeId, propId, verId string) {
	t.Helper()
	coll, err := db.Collection(ctx, typeId+"_properties")
	require.NoError(t, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString(propId))
	doc.Set("name", a.NewString(propId))
	doc.Set("kind", a.NewString("string"))
	ver := a.NewObject()
	ver.Set("id", a.NewString(verId))
	doc.Set("_ver", ver)
	require.NoError(t, coll.Insert(ctx, doc))
}

// A frozen owner answers every lookup from the definitions it held when it
// was frozen, whatever happens to its collections; its own view reads them.
func TestLiveRegistry_FrozenOwnerServesWhatItHeld(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const owner, other = "typeT", "typeU"
	insertPropDef(t, ctx, db, owner, "p1", "v1")
	insertPropDef(t, ctx, db, owner, "p2", "v2")
	insertShortId(t, ctx, db, defRow{owner, "s1", "v1"})
	insertShortId(t, ctx, db, defRow{owner, "s2", "v2"})
	insertPropDef(t, ctx, db, other, "q1", "v1")

	r := types.NewLiveRegistry(db, staticOverlay())
	require.False(t, r.IsFrozen(owner))
	require.NoError(t, r.Freeze(ctx, owner))
	require.True(t, r.IsFrozen(owner))

	for _, name := range []string{owner + "_properties", owner + "_shortIds"} {
		coll, err := db.OpenCollection(ctx, name)
		require.NoError(t, err)
		require.NoError(t, coll.Drop(ctx))
	}
	// The replay has landed one definition so far.
	insertPropDef(t, ctx, db, owner, "p1", "v9")

	frozen := func(t *testing.T) {
		t.Helper()
		kind, ok := r.LookupKind(owner, "p2")
		assert.True(t, ok)
		assert.Equal(t, schema.KindString, kind)
		assert.True(t, r.TypeKnown(owner))
		props, ok := r.PropsOf(owner)
		assert.True(t, ok)
		assert.Len(t, props, 2)
		known, err := r.KnownShortId(ctx, owner, "s2")
		require.NoError(t, err)
		assert.True(t, known)
		known, err = r.KnownShortId(ctx, owner, "absent")
		require.NoError(t, err)
		assert.False(t, known)
		latest, err := r.LatestShortId(ctx, owner)
		require.NoError(t, err)
		assert.Equal(t, "s2", latest)
		missing, err := r.KnownShortIds(ctx, owner, []string{"s1", "absent", "s2"})
		require.NoError(t, err)
		assert.Equal(t, []string{"absent"}, missing)
		written, err := r.WriteShortIds(ctx, owner, []string{"p1", "absent"})
		require.NoError(t, err)
		assert.Equal(t, []string{"s2", "s1"}, written)
	}
	frozen(t)

	// A second freeze keeps the view: the collections hold a replay in progress.
	require.NoError(t, r.Freeze(ctx, owner))
	frozen(t)

	// The owner's own view reads what the replay has landed.
	own := r.Own(owner)
	props, ok := own.PropsOf(owner)
	assert.True(t, ok)
	assert.Len(t, props, 1)
	known, err := own.KnownShortId(ctx, owner, "s2")
	require.NoError(t, err)
	assert.False(t, known)
	missing, err := own.KnownShortIds(ctx, owner, []string{"s1", "s2"})
	require.NoError(t, err)
	assert.Equal(t, []string{"s1", "s2"}, missing)
	_, ok = own.LookupKind(owner, "p2")
	assert.False(t, ok)
	// Another owner's view is the frozen one, and other owners read as ever.
	_, ok = r.Own(other).LookupKind(owner, "p2")
	assert.True(t, ok)
	_, ok = r.LookupKind(other, "q1")
	assert.True(t, ok)

	assert.True(t, r.Unfreeze(owner))
	assert.False(t, r.Unfreeze(owner))
	assert.False(t, r.IsFrozen(owner))
	props, ok = r.PropsOf(owner)
	assert.True(t, ok)
	assert.Len(t, props, 1)
}

// freezeOnOpenDB runs onOpen ahead of each collection open.
type freezeOnOpenDB struct {
	anystore.DB
	onOpen func(name string)
}

func (d *freezeOnOpenDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	d.onOpen(name)
	return d.DB.OpenCollection(ctx, name)
}

// A lookup that started before the owner's rebuild froze it reads the wiped
// collections: it answers from the frozen view.
func TestLiveRegistry_LookupAcrossTheFreezeServesTheFrozenView(t *testing.T) {
	ctx := context.Background()
	const owner = "typeT"
	for _, tc := range []struct {
		name   string
		lookup func(t *testing.T, r *types.LiveRegistry)
	}{
		{"PropsOf", func(t *testing.T, r *types.LiveRegistry) {
			props, ok := r.PropsOf(owner)
			assert.True(t, ok)
			assert.Len(t, props, 2)
		}},
		{"LookupKind", func(t *testing.T, r *types.LiveRegistry) {
			kind, ok := r.LookupKind(owner, "p2")
			assert.True(t, ok)
			assert.Equal(t, schema.KindString, kind)
		}},
		{"LatestShortId", func(t *testing.T, r *types.LiveRegistry) {
			latest, err := r.LatestShortId(ctx, owner)
			require.NoError(t, err)
			assert.Equal(t, "s2", latest)
		}},
		{"WriteShortIds", func(t *testing.T, r *types.LiveRegistry) {
			written, err := r.WriteShortIds(ctx, owner, []string{"p1"})
			require.NoError(t, err)
			assert.Equal(t, []string{"s2", "s1"}, written)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = raw.Close() })
			insertPropDef(t, ctx, raw, owner, "p1", "v1")
			insertPropDef(t, ctx, raw, owner, "p2", "v2")
			insertShortId(t, ctx, raw, defRow{owner, "s1", "v1"})
			insertShortId(t, ctx, raw, defRow{owner, "s2", "v2"})

			db := &freezeOnOpenDB{DB: raw}
			r := types.NewLiveRegistry(db, nil)
			crossed := false
			// The rebuild freezes the owner and wipes it under the lookup's first read.
			db.onOpen = func(string) {
				if crossed {
					return
				}
				crossed = true
				require.NoError(t, r.Freeze(ctx, owner))
				for _, name := range []string{owner + "_properties", owner + "_shortIds"} {
					coll, err := raw.OpenCollection(ctx, name)
					require.NoError(t, err)
					require.NoError(t, coll.Drop(ctx))
				}
			}
			tc.lookup(t, r)
			require.True(t, crossed)
		})
	}
}

// An owner without a properties collection stays unknown while frozen, and
// one with an empty collection stays known with no properties.
func TestLiveRegistry_FrozenOwnerKeepsUnknownApartFromEmpty(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	insertShortId(t, ctx, db, defRow{"datasetsOnly", "s1", "v1"})
	_, err = db.Collection(ctx, "noProps_properties")
	require.NoError(t, err)

	r := types.NewLiveRegistry(db, nil)
	require.NoError(t, r.Freeze(ctx, "datasetsOnly"))
	require.NoError(t, r.Freeze(ctx, "noProps"))

	props, ok := r.PropsOf("datasetsOnly")
	assert.False(t, ok)
	assert.Nil(t, props)
	assert.False(t, r.TypeKnown("datasetsOnly"))
	known, err := r.KnownShortId(ctx, "datasetsOnly", "s1")
	require.NoError(t, err)
	assert.True(t, known)

	props, ok = r.PropsOf("noProps")
	assert.True(t, ok)
	assert.Empty(t, props)
	assert.True(t, r.TypeKnown("noProps"))
	latest, err := r.LatestShortId(ctx, "noProps")
	require.NoError(t, err)
	assert.Empty(t, latest)

	r.UnfreezeAll()
	assert.False(t, r.IsFrozen("noProps"))
}
