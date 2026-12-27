package anysyncsdk

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
	"github.com/anyproto/any-sync-sdk/space"
)

var flText = space.DatasetFieldDraft{Key: "text", Kind: space.PropertyKindString, MutableBy: space.MutableByAnyone}

// flType creates a type with one records dataset, `notes`, and an object of it.
func flType(t *testing.T, ctx context.Context, sp space.Space, notes space.DatasetDraft) (typeId, objectId string) {
	t.Helper()
	typeId, err := sp.Types().Create(ctx, space.TypeCreateParams{Name: "Note"})
	require.NoError(t, err)
	notes.Key, notes.IdRule = "notes", space.IdUser
	_, err = sp.Types().AddPart(ctx, typeId, space.PartDraft{Key: "notes", Datasets: []space.DatasetDraft{notes}})
	require.NoError(t, err)
	objectId, err = sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
	require.NoError(t, err)
	return typeId, objectId
}

func flParts(t *testing.T, ctx context.Context, sp space.Space, typeId string) []space.PartDef {
	t.Helper()
	parts, err := sp.Types().Parts(ctx, typeId)
	require.NoError(t, err)
	return parts
}

// flNotes returns the dataset `notes` of a type made by flType.
func flNotes(t *testing.T, ctx context.Context, sp space.Space, typeId string) space.DatasetDef {
	t.Helper()
	parts := flParts(t, ctx, sp, typeId)
	require.Len(t, parts, 1)
	require.Len(t, parts[0].Datasets, 1)
	return parts[0].Datasets[0]
}

func flModify(t *testing.T, ctx context.Context, sp space.Space, objectId, dataset string, rec space.RecordModify) {
	t.Helper()
	res, err := sp.Modify(ctx, space.ModifyBatch{ObjectId: objectId, Dataset: dataset, Records: []space.RecordModify{rec}})
	require.NoError(t, err)
	require.Empty(t, res.Rejections)
}

func flRecord(id, text string) space.RecordModify {
	return space.RecordModify{Id: id, Upsert: true, Ops: []space.Op{{Type: space.OpSet, Path: "text", Value: text}}}
}

// flUsable checks that the space takes a new type, a new object and a record.
func flUsable(t *testing.T, ctx context.Context, sp space.Space) {
	t.Helper()
	typeId, objectId := flType(t, ctx, sp, space.DatasetDraft{Fields: []space.DatasetFieldDraft{flText}})
	flModify(t, ctx, sp, objectId, typeId+"_notes", flRecord("r1", "one"))
	assert.Equal(t, map[string]map[string]any{"r1": {"text": "one"}}, cfRecordsOf(t, ctx, sp, objectId, typeId+"_notes"))
}

// A call that would leave a records dataset without fields is refused and
// writes nothing.
func TestSDK_FieldlessDatasetRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk, _ := openOffline(t, ctx, t.TempDir())

	fieldless := space.DatasetDraft{Key: "log"}
	part := space.PartDraft{Key: "log", Datasets: []space.DatasetDraft{fieldless}}
	for name, call := range map[string]func(sp space.Space, typeId string, notes space.DatasetDef) error{
		"AddPart": func(sp space.Space, typeId string, _ space.DatasetDef) error {
			_, err := sp.Types().AddPart(ctx, typeId, part)
			return err
		},
		"AddDataset": func(sp space.Space, typeId string, notes space.DatasetDef) error {
			_, err := sp.Types().AddDataset(ctx, typeId, notes.PartId, fieldless)
			return err
		},
		"RemoveDatasetField": func(sp space.Space, typeId string, notes space.DatasetDef) error {
			return sp.Types().RemoveDatasetField(ctx, typeId, notes.Fields[0].Id)
		},
		"bundle": func(sp space.Space, _ string, _ space.DatasetDef) error {
			_, _, err := sp.Bundles().Ensure(ctx, space.EnsureBundleRequest{Id: "log/v1", Name: "Log", Parts: []space.PartDraft{part}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: name})
			require.NoError(t, err)
			typeId, objectId := flType(t, ctx, sp, space.DatasetDraft{Fields: []space.DatasetFieldDraft{flText}})
			before := flParts(t, ctx, sp, typeId)

			assert.ErrorIs(t, call(sp, typeId, flNotes(t, ctx, sp, typeId)), schema.ErrDecl)

			assert.Equal(t, before, flParts(t, ctx, sp, typeId))
			_, err = sp.Bundles().Get(ctx, "log/v1")
			assert.ErrorIs(t, err, space.ErrBundleUnknown)
			flUsable(t, ctx, sp)
			flModify(t, ctx, sp, objectId, typeId+"_notes", flRecord("r1", "one"))
		})
	}
}

// A dynamic dataset needs no field: it is declared without one and gives
// up its last.
func TestSDK_DynamicDatasetWithoutFields(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	sdk, _ := openOffline(t, ctx, t.TempDir())
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Dynamic"})
	require.NoError(t, err)

	typeId, objectId := flType(t, ctx, sp, space.DatasetDraft{Dynamic: true})
	notes := flNotes(t, ctx, sp, typeId)
	flModify(t, ctx, sp, objectId, notes.Collection, flRecord("r1", "one"))
	fieldId, err := sp.Types().AddDatasetField(ctx, typeId, notes.Id, flText)
	require.NoError(t, err)
	require.NoError(t, sp.Types().RemoveDatasetField(ctx, typeId, fieldId))

	assert.Equal(t, notes, flNotes(t, ctx, sp, typeId))
	assert.False(t, notes.Invalid, notes.InvalidReason)
	flModify(t, ctx, sp, objectId, notes.Collection, flRecord("r2", "two"))
	assert.Equal(t, map[string]map[string]any{"r1": {"text": "one"}, "r2": {"text": "two"}},
		cfRecordsOf(t, ctx, sp, objectId, notes.Collection))
	flUsable(t, ctx, sp)
}

// A space that holds a records dataset without fields opens and works. The
// dataset takes no records until a field repairs it, and it can be removed.
func TestSDK_SpaceHoldingAFieldlessDataset(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dataDir := t.TempDir()
	sdk, closeSDK := openOffline(t, ctx, dataDir)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Fieldless"})
	require.NoError(t, err)
	oneField := space.DatasetDraft{Fields: []space.DatasetFieldDraft{flText}}
	healthy, other := flType(t, ctx, sp, oneField)
	objects := map[string]string{}
	var typeIds []string
	for range 3 {
		typeId, objectId := flType(t, ctx, sp, oneField)
		flModify(t, ctx, sp, objectId, typeId+"_notes", flRecord("r1", "old"))
		typeIds, objects[typeId] = append(typeIds, typeId), objectId
	}
	for _, typeId := range typeIds {
		// Past the checks of the Types API, as a synced change arrives.
		flModify(t, ctx, sp, typeId, typetype.DatasetDefs, space.RecordModify{
			Id: flNotes(t, ctx, sp, typeId).Fields[0].Id, Ops: []space.Op{{Type: space.OpDelete}}})
	}
	require.NoError(t, closeSDK())

	sdk, _ = openOffline(t, ctx, dataDir)
	sp, err = sdk.Spaces().Get(ctx, sp.Id())
	require.NoError(t, err)
	flUsable(t, ctx, sp)
	flModify(t, ctx, sp, other, healthy+"_notes", flRecord("r1", "one"))
	for typeId, objectId := range objects {
		notes := flNotes(t, ctx, sp, typeId)
		assert.True(t, notes.Invalid)
		assert.Contains(t, notes.InvalidReason, "at least one field")
		assert.False(t, slices.ContainsFunc(sp.Datasets(), func(d space.DatasetSchema) bool { return d.Name == notes.Collection }))
		_, err = sp.Modify(ctx, space.ModifyBatch{ObjectId: objectId, Dataset: notes.Collection, Records: []space.RecordModify{flRecord("r2", "two")}})
		assert.ErrorIs(t, err, space.ErrDatasetUnknown)
		_, err = sp.Objects().Create(ctx, space.CreateObjectOpts{Type: typeId})
		assert.NoError(t, err)
	}

	repaired, removed, partless := typeIds[0], typeIds[1], typeIds[2]
	_, err = sp.Types().AddDatasetField(ctx, repaired, flNotes(t, ctx, sp, repaired).Id, flText)
	require.NoError(t, err)
	flModify(t, ctx, sp, objects[repaired], repaired+"_notes", flRecord("r2", "two"))
	assert.Equal(t, map[string]map[string]any{"r1": {"text": "old"}, "r2": {"text": "two"}},
		cfRecordsOf(t, ctx, sp, objects[repaired], repaired+"_notes"))
	require.NoError(t, sp.Types().RemoveDataset(ctx, removed, flNotes(t, ctx, sp, removed).Id))
	assert.Empty(t, flParts(t, ctx, sp, removed)[0].Datasets)
	require.NoError(t, sp.Types().RemovePart(ctx, partless, flNotes(t, ctx, sp, partless).PartId))
	assert.Empty(t, flParts(t, ctx, sp, partless))
	flUsable(t, ctx, sp)
}
