package anysyncsdk

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
	"github.com/anyproto/any-sync-sdk/space"
)

// A field the dataset-definition handler would drop fails the call that
// declares it, and nothing is written.
func TestSDK_RefusedDatasetField(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk, _ := openOffline(t, ctx, t.TempDir())
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Fields"})
	require.NoError(t, err)

	calls := map[string]func(typeId string, notes space.DatasetDef, field space.DatasetFieldDraft) error{
		"AddPart": func(typeId string, _ space.DatasetDef, field space.DatasetFieldDraft) error {
			_, err := sp.Types().AddPart(ctx, typeId, space.PartDraft{Key: "log", Datasets: []space.DatasetDraft{
				{Key: "log", Fields: []space.DatasetFieldDraft{field, flText}},
			}})
			return err
		},
		"AddDataset": func(typeId string, notes space.DatasetDef, field space.DatasetFieldDraft) error {
			_, err := sp.Types().AddDataset(ctx, typeId, notes.PartId, space.DatasetDraft{
				Key: "log", Fields: []space.DatasetFieldDraft{field, flText},
			})
			return err
		},
		"AddDatasetField": func(typeId string, notes space.DatasetDef, field space.DatasetFieldDraft) error {
			_, err := sp.Types().AddDatasetField(ctx, typeId, notes.Id, field)
			return err
		},
		"bundle": func(_ string, _ space.DatasetDef, field space.DatasetFieldDraft) error {
			_, _, err := sp.Bundles().Ensure(ctx, space.EnsureBundleRequest{Id: "log/v1", Name: "Log", Parts: []space.PartDraft{
				{Key: "log", Datasets: []space.DatasetDraft{{Key: "log", Fields: []space.DatasetFieldDraft{field, flText}}}},
			}})
			return err
		},
	}
	for name, field := range map[string]space.DatasetFieldDraft{
		"id":                      {Key: "id", Kind: space.PropertyKindString},
		"leading underscore":      {Key: "_note", Kind: space.PropertyKindString},
		"dot":                     {Key: "a.b", Kind: space.PropertyKindString},
		"empty":                   {Kind: space.PropertyKindString},
		"version default":         {Key: "*", Kind: space.PropertyKindString},
		"unknown scope":           {Key: "note", Kind: space.PropertyKindString, Scope: space.Scope(99)},
		"unknown shape kind":      {Key: "note", Shape: &handler.FieldShape{Kind: schema.Kind(99)}},
		"stamp, no shape kind":    {Key: "by", Stamp: space.StampCreator, Shape: &handler.FieldShape{}},
		"derived without a stamp": {Key: "total", Kind: space.PropertyKindNumber, Scope: space.ScopeDerived},
	} {
		for call, declare := range calls {
			t.Run(name+"/"+call, func(t *testing.T) {
				typeId, _ := flType(t, ctx, sp, space.DatasetDraft{Fields: []space.DatasetFieldDraft{flText}})
				before := flParts(t, ctx, sp, typeId)

				err := declare(typeId, flNotes(t, ctx, sp, typeId), field)
				assert.ErrorIs(t, err, typetype.ErrBadDatasetDef)
				if call == "bundle" {
					assert.ErrorIs(t, err, space.ErrBundleBadRequest)
				}

				assert.Equal(t, before, flParts(t, ctx, sp, typeId))
				_, err = sp.Bundles().Get(ctx, "log/v1")
				assert.ErrorIs(t, err, space.ErrBundleUnknown)
			})
		}
	}
}
