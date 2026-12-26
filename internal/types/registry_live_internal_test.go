package types

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The freeze records, for every property, the shortId of the change that
// created it: the two rows carry the same creation version. A change that
// creates several properties mints one shortId for all of them.
func TestFreeze_CapturesTheCreatingShortIds(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "t.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const owner = "typeT"
	row := func(dataset, id, version string, kind string) {
		t.Helper()
		coll, err := db.Collection(ctx, owner+"_"+dataset)
		require.NoError(t, err)
		a := &anyenc.Arena{}
		doc := a.NewObject()
		doc.Set("id", a.NewString(id))
		ver := a.NewObject()
		ver.Set("id", a.NewString(version))
		doc.Set("_ver", ver)
		if kind != "" {
			doc.Set("kind", a.NewString(kind))
		}
		require.NoError(t, coll.Insert(ctx, doc))
	}
	row("properties", "first", "v1", "string")
	row("shortIds", "s1", "v1", "")
	// One change created two properties.
	row("properties", "second", "v2", "string")
	row("properties", "third", "v2", "number")
	row("shortIds", "s2", "v2", "")
	// No shortId row carries this property's version.
	row("properties", "stray", "v9", "string")

	r := NewLiveRegistry(db, nil)
	require.NoError(t, r.Freeze(ctx, owner))
	defs := r.frozenFor(owner)
	require.NotNil(t, defs)
	assert.Equal(t, map[string]string{"first": "s1", "second": "s2", "third": "s2"}, defs.creating)
	assert.Equal(t, "s2", defs.latest)
}
