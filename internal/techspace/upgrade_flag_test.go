package techspace_test

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
)

func TestSpaceIndex_UpgradeRequiredIsLocalScope(t *testing.T) {
	ds := techspace.SpaceIndexSchema()
	sc, ok := ds.ScopeOf(techspace.FieldUpgradeRequired)
	require.True(t, ok)
	assert.Equal(t, schema.ScopeLocal, sc)

	var a anyenc.Arena
	row := a.NewObject()
	row.Set("id", a.NewString("sp-1"))
	assert.False(t, techspace.DecodeSpaceIndexRecord(row).UpgradeRequired)

	row.Set(techspace.FieldUpgradeRequired, a.NewTrue())
	assert.True(t, techspace.DecodeSpaceIndexRecord(row).UpgradeRequired)
}

func TestCRDTVersion_OutrankedLowerStampSignalsReassert(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "outranked.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	var outranked []crdt.VersionId
	ctrl, err := crdt.NewController(ctx, "idx-1", db, crdt.HandlerReg{
		Name: techspace.CRDTVersionDataset,
		Handler: techspace.CRDTVersionHandler{
			OnOutranked: func(orderId crdt.VersionId) { outranked = append(outranked, orderId) },
		},
		Schema: techspace.CRDTVersionSchema(),
	})
	require.NoError(t, err)

	var a anyenc.Arena
	require.NoError(t, ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId:    "idx-1",
		Dataset:     techspace.CRDTVersionDataset,
		ChangeId:    "ch-b1",
		VersionId:   "01-b",
		DataVersion: techspace.CRDTVersionHandlerVersion,
		Records: []crdt.RecordChange{{
			Id:     techspace.CRDTVersionRecordId,
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{techspace.FieldCRDTVersion}, Payload: a.NewNumberInt(3)}},
		}},
	}))

	_ = ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId:    "idx-1",
		Dataset:     techspace.CRDTVersionDataset,
		ChangeId:    "ch-a0",
		VersionId:   "01-a",
		DataVersion: techspace.CRDTVersionHandlerVersion,
		Records: []crdt.RecordChange{{
			Id:     techspace.CRDTVersionRecordId,
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{techspace.FieldCRDTVersion}, Payload: a.NewNumberInt(2)}},
		}},
	})
	assert.Empty(t, outranked)

	_ = ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId:    "idx-1",
		Dataset:     techspace.CRDTVersionDataset,
		ChangeId:    "ch-a1",
		VersionId:   "01-z",
		DataVersion: techspace.CRDTVersionHandlerVersion,
		Records: []crdt.RecordChange{{
			Id:     techspace.CRDTVersionRecordId,
			Upsert: true,
			Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{techspace.FieldCRDTVersion}, Payload: a.NewNumberInt(2)}},
		}},
	})
	assert.Equal(t, []crdt.VersionId{"01-z"}, outranked)
}
