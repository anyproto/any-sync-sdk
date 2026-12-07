package crdt

import (
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

type captureCreateOpsHandler struct {
	DefaultHandler
	called    bool
	opsWasNil bool
	opsLen    int
}

func (h *captureCreateOpsHandler) BeforeCreate(_ *ChangeCtx, rec *RecordChange, _ *Sink) error {
	h.called = true
	h.opsWasNil = rec.Ops == nil
	h.opsLen = len(rec.Ops)
	return nil
}

func TestApply_AllOpsFilteredOut_HandlerSeesNilOps(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "test.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	h := &captureCreateOpsHandler{}
	ds := schema.Dataset{Fields: []schema.Field{
		{Id: "name", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
		{Id: "status", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
	}}
	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{
		Name:    testDS,
		Version: 1,
		Handler: h,
		Schema:  ds,
	})
	require.NoError(t, err)

	arena := &anyenc.Arena{}
	ch := Change{
		ObjectId:  "obj1",
		Dataset:   testDS,
		VersionId: "v1",
		AddSeq:    1,
		Records: []RecordChange{{
			Id:     "r1",
			Upsert: true,
			Ops: []Op{
				{Type: OpSet, Path: []string{"status"}, Payload: arena.NewString("local-only")},
				{Type: OpSet, Path: []string{"undeclared"}, Payload: arena.NewString("dropped")},
			},
		}},
	}

	res, err := ctrl.ApplyChangeWithResult(ctx, ch)
	require.NoError(t, err)
	require.Len(t, res.Rejections, 2)
	require.True(t, h.called, "BeforeCreate must run on upsert even when all input ops were filtered")
	assert.Zero(t, h.opsLen)
	assert.True(t, h.opsWasNil, "all ops filtered out must leave RecordChange.Ops == nil")
}

type mutatingMetaHandler struct {
	DefaultHandler
	mutatedCreates  int
	mutatedModifies int
}

func (h *mutatingMetaHandler) BeforeCreate(cctx *ChangeCtx, _ *RecordChange, _ *Sink) error {
	h.mutatedCreates++
	cctx.Change.Route = RouteLocal
	cctx.Change.OriginalFormatVersion = 99
	return nil
}

func (h *mutatingMetaHandler) BeforeModify(cctx *ChangeCtx, _ *RecordChange, _ *Op, _ *Sink) error {
	h.mutatedModifies++
	cctx.Change.Route = RouteLocal
	cctx.Change.OriginalFormatVersion = 99
	return nil
}

func TestApply_HandlerMutatingChangeRouteAndOrigFV_PreservesPreboundMeta(t *testing.T) {
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "test.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	h := &mutatingMetaHandler{}
	ctrl, err := NewController(ctx, "obj1", db, HandlerReg{
		Name:          testDS,
		Version:       1,
		FormatVersion: 2,
		Handler:       h,
		Schema:        dynSchema,
	})
	require.NoError(t, err)

	arena := &anyenc.Arena{}
	createCh := Change{
		ObjectId:      "obj1",
		Dataset:       testDS,
		VersionId:     "v1",
		AddSeq:        7,
		FormatVersion: 2,
		Records: []RecordChange{{
			Id:     "r1",
			Upsert: true,
			Ops:    []Op{{Type: OpSet, Path: []string{"k"}, Payload: arena.NewString("a")}},
		}},
	}
	require.NoError(t, ctrl.ApplyChange(ctx, createCh))
	assert.Equal(t, 1, h.mutatedCreates)
	assert.Equal(t, uint64(7), ctrl.MaxAddSeq(), "synced change must advance MaxAddSeq despite handler mutating Route")
	assert.Empty(t, ctrl.UpgradeVersions(), "handler mutating OriginalFormatVersion must not record a spurious upgrade mark")

	modifyCh := Change{
		ObjectId:      "obj1",
		Dataset:       testDS,
		VersionId:     "v2",
		AddSeq:        12,
		FormatVersion: 2,
		Records: []RecordChange{{
			Id:  "r1",
			Ops: []Op{{Type: OpSet, Path: []string{"k"}, Payload: arena.NewString("b")}},
		}},
	}
	require.NoError(t, ctrl.ApplyChange(ctx, modifyCh))
	assert.Equal(t, 1, h.mutatedModifies)
	assert.Equal(t, uint64(12), ctrl.MaxAddSeq())
	assert.Empty(t, ctrl.UpgradeVersions())

	metaColl, err := db.OpenCollection(ctx, MetaCollectionName)
	require.NoError(t, err)
	row, ok, err := ReadMetaRow(ctx, metaColl, "obj1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, uint64(12), row.MaxAddSeq)
	assert.Empty(t, row.UpgradeVersions)
}
