package spaceobjects

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/types"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

// stubHandler is the minimal Handler used to exercise registration
// validation without standing up an actual apply pipeline. Name /
// version / indexes live on the handler.Dataset, not here.
type stubHandler struct{}

func (stubHandler) Init(_ context.Context) error { return nil }
func (stubHandler) BeforeCreate(*handler.ChangeCtx, *handler.RecordChange, *handler.Sink) error {
	return nil
}
func (stubHandler) BeforeModify(*handler.ChangeCtx, *handler.RecordChange, *handler.Op, *handler.Sink) error {
	return nil
}
func (stubHandler) BeforeDelete(*handler.ChangeCtx, *handler.RecordChange, *handler.Sink) error {
	return nil
}

func TestValidateExternalTypes(t *testing.T) {
	cases := []struct {
		name     string
		extTypes []handler.Type
		err      string
	}{
		{
			name:     "empty ok",
			extTypes: nil,
		},
		{
			name: "valid single dataset",
			extTypes: []handler.Type{
				{Id: "movie", Datasets: []handler.Dataset{
					{Name: "scenes", DataVersion: "scenes-v1", Handler: stubHandler{}},
				}},
			},
		},
		{
			name: "valid: one type owns many datasets",
			extTypes: []handler.Type{
				{Id: "movie", Datasets: []handler.Dataset{
					{Name: "scenes", DataVersion: "scenes-v1", Handler: stubHandler{}},
					{Name: "credits", DataVersion: "credits-v1", Handler: stubHandler{}},
				}},
				{Id: "task", Datasets: []handler.Dataset{
					{Name: "subtasks", DataVersion: "subtasks-v1", Handler: stubHandler{}},
				}},
			},
		},
		{
			name:     "valid: pure-declaration type (no datasets, no properties)",
			extTypes: []handler.Type{{Id: "tag"}},
		},
		{
			name: "valid: property-only type",
			extTypes: []handler.Type{{
				Id: "nav",
				Properties: []handler.PropertyDecl{
					{Id: "type", Kind: handler.PropertyKindNumber},
					{Id: "pos", Kind: handler.PropertyKindString},
				},
			}},
		},
		{
			name: "valid: datasets + properties on one type",
			extTypes: []handler.Type{{
				Id:         "doc",
				Datasets:   []handler.Dataset{{Name: "doc_blocks", DataVersion: "doc-v1", Handler: stubHandler{}}},
				Properties: []handler.PropertyDecl{{Id: "title", Kind: handler.PropertyKindString}},
			}},
		},
		{
			name:     "empty type id",
			extTypes: []handler.Type{{Id: "", Datasets: []handler.Dataset{{Name: "x", DataVersion: "v1", Handler: stubHandler{}}}}},
			err:      "empty Id",
		},
		{
			name: "duplicate type id",
			extTypes: []handler.Type{
				{Id: "movie", Datasets: []handler.Dataset{{Name: "a", DataVersion: "v1", Handler: stubHandler{}}}},
				{Id: "movie", Datasets: []handler.Dataset{{Name: "b", DataVersion: "v1", Handler: stubHandler{}}}},
			},
			err: `duplicate type Id "movie"`,
		},
		{
			name: "property with invalid kind",
			extTypes: []handler.Type{{
				Id:         "nav",
				Properties: []handler.PropertyDecl{{Id: "pos"}}, // zero Kind
			}},
			err: "invalid Kind",
		},
		{
			name: "property with reserved id",
			extTypes: []handler.Type{{
				Id:         "nav",
				Properties: []handler.PropertyDecl{{Id: "_x", Kind: handler.PropertyKindString}},
			}},
			err: "reserved or invalid Id",
		},
		{
			name: "duplicate property id",
			extTypes: []handler.Type{{
				Id: "nav",
				Properties: []handler.PropertyDecl{
					{Id: "pos", Kind: handler.PropertyKindString},
					{Id: "pos", Kind: handler.PropertyKindNumber},
				},
			}},
			err: "duplicate property Id",
		},
		{
			name:     "nil handler",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{Name: "x", DataVersion: "v1"}}}},
			err:      "nil Handler",
		},
		{
			name:     "empty dataset name",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{DataVersion: "v1", Handler: stubHandler{}}}}},
			err:      "empty Name",
		},
		{
			name:     "empty data version allowed",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{Name: "x", Handler: stubHandler{}}}}},
		},
		{
			name:     "negative format version",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{Name: "x", FormatVersion: -1, Handler: stubHandler{}}}}},
			err:      "negative FormatVersion",
		},
		{
			name:     "collides with built-in objects",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{Name: "objects", DataVersion: "v1", Handler: stubHandler{}}}}},
			err:      `"objects" is reserved`,
		},
		{
			name:     "collides with built-in properties",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{Name: "properties", DataVersion: "v1", Handler: stubHandler{}}}}},
			err:      `"properties" is reserved`,
		},
		{
			name:     "collides with built-in shortIds",
			extTypes: []handler.Type{{Id: "movie", Datasets: []handler.Dataset{{Name: "shortIds", DataVersion: "v1", Handler: stubHandler{}}}}},
			err:      `"shortIds" is reserved`,
		},
		{
			name: "duplicate dataset across same type",
			extTypes: []handler.Type{{
				Id: "movie",
				Datasets: []handler.Dataset{
					{Name: "scenes", DataVersion: "v1", Handler: stubHandler{}},
					{Name: "scenes", DataVersion: "v2", Handler: stubHandler{}},
				},
			}},
			err: `duplicate dataset name "scenes"`,
		},
		{
			name: "duplicate dataset across types",
			extTypes: []handler.Type{
				{Id: "movie", Datasets: []handler.Dataset{{Name: "scenes", DataVersion: "v1", Handler: stubHandler{}}}},
				{Id: "task", Datasets: []handler.Dataset{{Name: "scenes", DataVersion: "v2", Handler: stubHandler{}}}},
			},
			err: `duplicate dataset name "scenes"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateExternalTypes(tc.extTypes)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.err)
		})
	}
}

// A registered collection declares properties under an id that must be
// its own: unique among collections, disjoint from the registered types
// and from every reserved id, and never a definition marker.
func TestValidateExternalCollections(t *testing.T) {
	extTypes := []handler.Type{{Id: "movie"}}
	goodColl := handler.Collection{Id: "shelf", Name: "Shelf",
		Properties: []handler.PropertyDecl{{Id: "pos", Kind: handler.PropertyKindString}}}
	require.NoError(t, ValidateExternalCollections(extTypes, []handler.Collection{goodColl}, nil))
	require.NoError(t, ValidateExternalCollections(nil, nil, nil))

	cases := []struct {
		name  string
		colls []handler.Collection
		err   string
	}{
		{"empty id", []handler.Collection{{Id: ""}}, "empty Id"},
		{"duplicate id", []handler.Collection{goodColl, {Id: "shelf"}}, `duplicate collection Id "shelf"`},
		{"clashes with a type", []handler.Collection{{Id: "movie"}}, `"movie" is also a registered type`},
		{"reserved collection id", []handler.Collection{{Id: "collection"}}, `"collection" is reserved for a built-in`},
		{"reserved any id", []handler.Collection{{Id: "any"}}, `"any" is reserved for a built-in`},
		{"type marker id", []handler.Collection{{Id: "__type__"}}, `"__type__" is a reserved marker`},
		{"collection marker id", []handler.Collection{{Id: "__collection__"}}, `"__collection__" is a reserved marker`},
		{"records module name", []handler.Collection{{Id: "records"}}, `"records" is also a module name`},
		{"bad property", []handler.Collection{{Id: "shelf",
			Properties: []handler.PropertyDecl{{Id: "_pos", Kind: handler.PropertyKindString}}}}, "_pos"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateExternalCollections(extTypes, tc.colls, nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.err)
		})
	}
	// A registered module owns an objects-row namespace under its name.
	err := ValidateExternalCollections(nil, []handler.Collection{{Id: "chat"}}, []handler.Module{{Name: "chat"}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"chat" is also a module name`)
}

func TestStore_DataVersion_External(t *testing.T) {
	extTypes := []handler.Type{
		{Id: "movie", Datasets: []handler.Dataset{
			{Name: "scenes", DataVersion: "scenes-v3", Handler: stubHandler{}},
		}},
	}
	require.NoError(t, ValidateExternalTypes(extTypes))

	store := NewStore(StoreConfig{SpaceId: "spaceA", ExtTypes: extTypes})

	// Built-in resolves with empty DataVersion (wire uses FormatVersion instead).
	v, err := store.DataVersion("objects")
	require.NoError(t, err)
	assert.Empty(t, v)

	// External type's dataset resolves.
	v, err = store.DataVersion("scenes")
	require.NoError(t, err)
	assert.Equal(t, "scenes-v3", v)

	// Unknown dataset still errors.
	_, err = store.DataVersion("nope")
	assert.True(t, errors.Is(err, ErrUnknownDataset))
}

// A registered dataset keeps its label on every change, a change to the
// objects row that writes under registered owners names nothing, and an
// unknown dataset is refused.
func TestStore_DataVersionForChange_Registered(t *testing.T) {
	ctx := context.Background()
	extTypes := []handler.Type{
		{Id: "movie", Datasets: []handler.Dataset{
			{Name: "scenes", DataVersion: "scenes-v3", Handler: stubHandler{}},
		}},
	}
	require.NoError(t, ValidateExternalTypes(extTypes))
	store := NewStore(StoreConfig{SpaceId: "spaceA", ExtTypes: extTypes})
	t.Cleanup(func() { _ = store.Close() })
	a := &anyenc.Arena{}
	set := func(path ...string) []crdt.RecordChange {
		return []crdt.RecordChange{{Id: "r1", Ops: []crdt.Op{{Type: crdt.OpSet, Path: path, Payload: a.NewString("x")}}}}
	}

	v, err := store.DataVersionForChange(ctx, &crdt.Change{Dataset: "scenes", Records: set("title")}, "movie")
	require.NoError(t, err)
	assert.Equal(t, "scenes-v3", v)

	v, err = store.DataVersionForChange(ctx, &crdt.Change{Dataset: properties.Dataset, Records: set("movie", "rating")}, "movie", "any")
	require.NoError(t, err)
	assert.Empty(t, v)

	_, err = store.DataVersionForChange(ctx, &crdt.Change{Dataset: "nope", Records: set("title")})
	require.ErrorIs(t, err, ErrUnknownDataset)
}

// landDefinition writes one row of a definition collection of typeId
// with the version of the change that wrote it.
func landDefinition(t *testing.T, ctx context.Context, store *Store, typeId, dataset string, row [2]string) {
	t.Helper()
	coll, err := store.db.Collection(ctx, types.CollectionName(typeId, dataset))
	require.NoError(t, err)
	require.NoError(t, coll.UpsertOne(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%q,"_ver":{"id":%q}}`, row[0], row[1]))))
}

// A change to the objects row names the properties a $set writes; an
// $unset names its owner only, and an owner with no id names nothing.
func TestStore_DataVersionForChange_ObjectsRow(t *testing.T) {
	ctx, store := gateStore(t)
	landDefinition(t, ctx, store, "typeT", typetype.ShortIdsDataset, [2]string{"sA", "v001"})
	landDefinition(t, ctx, store, "typeT", typetype.ShortIdsDataset, [2]string{"sB", "v002"})
	landDefinition(t, ctx, store, "typeT", typetype.DatasetPropertyDefs, [2]string{"p1", "v001"})
	lookups := countLookups(store)
	stamp := func(t *testing.T, op crdt.Op, extraOwners ...string) string {
		t.Helper()
		lookups.opened = nil
		ch := &crdt.Change{Dataset: properties.Dataset, Records: []crdt.RecordChange{{Id: "obj-X", Ops: []crdt.Op{op}}}}
		v, err := store.DataVersionForChange(ctx, ch, extraOwners...)
		require.NoError(t, err)
		return v
	}
	const latest, both = "typeT:sB", "typeT:sA;typeT:sB"
	namespace := func() *anyenc.Value { return anyenc.MustParseJson(`{"p1":"x"}`) }
	row := func() *anyenc.Value { return anyenc.MustParseJson(`{"typeT":{"p1":"x"}}`) }

	assert.Equal(t, both, stamp(t, crdt.Op{Type: crdt.OpSet, Path: []string{"typeT"}, Payload: namespace()}))
	assert.Equal(t, latest, stamp(t, crdt.Op{Type: crdt.OpUnset, Path: []string{"typeT"}, Payload: namespace()}))
	assert.Equal(t, both, stamp(t, crdt.Op{Type: crdt.OpSet, Payload: row()}))
	assert.Equal(t, latest, stamp(t, crdt.Op{Type: crdt.OpUnset, Payload: row()}))
	assert.Equal(t, both, stamp(t, crdt.Op{Type: crdt.OpUnset, Path: []string{"typeT", "p1"}}))

	assert.Equal(t, latest, stamp(t, crdt.Op{Type: crdt.OpSet, Path: []string{"typeT", "pUnknown"}, Payload: anyenc.MustParseJson(`"x"`)}, "", "typeT"))
	assert.Equal(t, []string{"typeT_shortIds"}, lookups.opened, "an owner with no id opens nothing")
	assert.Empty(t, stamp(t, crdt.Op{Type: crdt.OpSet, Payload: anyenc.MustParseJson(`{"":{"p1":"x"}}`)}))
	assert.Empty(t, lookups.opened)
}

func TestStore_DatasetOwner(t *testing.T) {
	extTypes := []handler.Type{
		{Id: "movie", Datasets: []handler.Dataset{
			{Name: "scenes", DataVersion: "v1", Handler: stubHandler{}},
			{Name: "credits", DataVersion: "v1", Handler: stubHandler{}},
		}},
		{Id: "nav", Properties: []handler.PropertyDecl{{Id: "pos", Kind: handler.PropertyKindString}}},
	}
	require.NoError(t, ValidateExternalTypes(extTypes))
	store := NewStore(StoreConfig{SpaceId: "spaceA", ExtTypes: extTypes})

	// Both datasets of one type map to that owner (N→1).
	owners, ok := store.DatasetOwners("scenes")
	assert.True(t, ok)
	assert.Equal(t, []string{"movie"}, owners)
	owners, ok = store.DatasetOwners("credits")
	assert.True(t, ok)
	assert.Equal(t, []string{"movie"}, owners)

	// Built-in and property-only types own no external dataset.
	_, ok = store.DatasetOwners("objects")
	assert.False(t, ok)
	_, ok = store.DatasetOwners("nope")
	assert.False(t, ok)
}
