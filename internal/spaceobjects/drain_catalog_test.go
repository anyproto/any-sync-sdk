package spaceobjects

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/types"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

func TestDrain_GroupCatalogChangeReloadsController(t *testing.T) {
	const (
		typeObj  = "type-notes"
		otherObj = "type-other"
	)
	for _, variant := range []string{"add", "remove"} {
		t.Run(variant, func(t *testing.T) {
			ctx := context.Background()
			db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "drain.db"), nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })

			seedTypeObject(t, ctx, db, "spaceA", typeObj)
			sp := newScriptSpace()
			store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
			t.Cleanup(func() { _ = store.Close() })
			sp.serve(t, store)

			a := &anyenc.Arena{}
			partId := typeObj + "-part-notes"
			part := a.NewObject()
			part.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindPart))
			part.Set(typetype.FieldKey, a.NewString("notes"))
			head := a.NewObject()
			head.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindDataset))
			head.Set(typetype.FieldKey, a.NewString("notes"))
			head.Set(typetype.DefFieldModule, a.NewString(types.RecordsModule))
			head.Set(typetype.DefFieldPart, a.NewString(partId))
			head.Set(typetype.DefFieldIdRule, a.NewString("user"))
			titleField := a.NewObject()
			titleField.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindField))
			titleField.Set(typetype.DefFieldDataset, a.NewString(typeObj+"-head-notes"))
			titleField.Set(typetype.FieldKey, a.NewString("title"))
			titleField.Set(typetype.FieldKind, a.NewString("string"))
			keepField := a.NewObject()
			keepField.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindField))
			keepField.Set(typetype.DefFieldDataset, a.NewString(typeObj+"-head-notes"))
			keepField.Set(typetype.FieldKey, a.NewString("keep"))
			keepField.Set(typetype.FieldKind, a.NewString("string"))

			mkSeed := func(id, rec string, v *anyenc.Value) crdt.Change {
				return crdt.Change{
					ChangeId:    id,
					Dataset:     typetype.DatasetDefs,
					DataVersion: typetype.DatasetDefsHandlerVersion,
					Records:     []crdt.RecordChange{{Id: rec, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: v}}}},
				}
			}
			tr := sp.tree(typeObj)
			tr.add(t, mkSeed("c-seed-part", partId, part))
			tr.add(t, mkSeed("c-seed-head", typeObj+"-head-notes", head))
			tr.add(t, mkSeed("c-seed-field", "field-"+typeObj+"notes", titleField))
			tr.add(t, mkSeed("c-seed-keep", "field-"+typeObj+"notes-keep", keepField))

			_, err = store.Get(ctx, typeObj)
			require.NoError(t, err)
			store.Drop(typeObj)

			dv := otherObj + ":sx"
			defsCh := crdt.Change{ChangeId: "c-defs", Dataset: typetype.DatasetDefs, DataVersion: dv}
			var dataField string
			if variant == "add" {
				bodyField := a.NewObject()
				bodyField.Set(typetype.DefFieldDef, a.NewString(typetype.DefKindField))
				bodyField.Set(typetype.DefFieldDataset, a.NewString(typeObj+"-head-notes"))
				bodyField.Set(typetype.FieldKey, a.NewString("body"))
				bodyField.Set(typetype.FieldKind, a.NewString("string"))
				defsCh.Records = []crdt.RecordChange{{
					Id:     "field-" + typeObj + "notes-body",
					Upsert: true,
					Ops:    []crdt.Op{{Type: crdt.OpSet, Payload: bodyField}},
				}}
				dataField = "body"
			} else {
				defsCh.Records = []crdt.RecordChange{{
					Id:  "field-" + typeObj + "notes",
					Ops: []crdt.Op{{Type: crdt.OpDelete}},
				}}
				dataField = "title"
			}
			dsName := types.CollectionName(typeObj, "notes")
			dataCh := crdt.Change{
				ChangeId:    "c-data",
				Dataset:     dsName,
				DataVersion: dv,
				Records: []crdt.RecordChange{{
					Id:     "r1",
					Upsert: true,
					Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{dataField}, Payload: a.NewString("val")}},
				}},
			}
			tr.add(t, defsCh)
			tr.add(t, dataCh)

			_, err = store.Get(ctx, typeObj)
			require.NoError(t, err)

			shortColl, err := db.Collection(ctx, otherObj+"_"+typetype.ShortIdsDataset)
			require.NoError(t, err)
			sdoc := a.NewObject()
			sdoc.Set("id", a.NewString("sx"))
			require.NoError(t, shortColl.UpsertOne(ctx, sdoc))

			require.NoError(t, store.Drain(ctx))
			obj, err := store.Get(ctx, typeObj)
			require.NoError(t, err)
			assert.False(t, store.controllerStaleFor(obj.Controller(), dsName))

			drainedDoc := obj.Controller().Get(ctx, dsName, "r1")
			require.NotNil(t, drainedDoc)
			if variant == "add" {
				assert.Equal(t, "val", drainedDoc.GetString("body"))
			} else {
				assert.Nil(t, drainedDoc.Get("title"))
			}

			require.NoError(t, store.Reindex(ctx, typeObj))
			require.NoError(t, store.Drain(ctx))
			rebuiltObj, err := store.Get(ctx, typeObj)
			require.NoError(t, err)
			rebuiltDoc := rebuiltObj.Controller().Get(ctx, dsName, "r1")
			require.NotNil(t, rebuiltDoc)
			assert.Equal(t, drainedDoc.GetString("body"), rebuiltDoc.GetString("body"))
			assert.Equal(t, drainedDoc.Get("title") != nil, rebuiltDoc.Get("title") != nil)
		})
	}
}
