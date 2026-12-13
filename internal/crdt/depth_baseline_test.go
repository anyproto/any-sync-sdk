package crdt

import (
	"context"
	"errors"
	"path/filepath"
	"strconv"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

func buildDeepObject(a *anyenc.Arena, levels int) *anyenc.Value {
	cur := a.NewString("leaf")
	for i := levels - 1; i >= 0; i-- {
		obj := a.NewObject()
		obj.Set("k", cur)
		cur = obj
	}
	return cur
}

func makeDeepPath(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "p" + strconv.Itoa(i)
	}
	return out
}

func TestUpgradeBaseline_ResetsSpaceAddSeqAndPreservesGenerationAndUV(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "baseline2.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	metaColl, err := db.Collection(ctx, MetaCollectionName)
	require.NoError(t, err)

	// Simulate a DB at _crdt_baseline = 1 (or pre-baseline v0.6.3) with space:<id> carrying q, gen, dh, dv, and uv.
	gen, err := LoadOrInitGeneration(ctx, metaColl, "sp-1")
	require.NoError(t, err)
	require.NotEmpty(t, gen)
	require.NoError(t, PersistSpaceMaxAddSeq(ctx, metaColl, "sp-1", 77))
	require.NoError(t, PersistSpaceDeletedGate(ctx, metaColl, "sp-1", SpaceDeletedGate{Head: "h-1", Version: 3}))
	require.NoError(t, RecordSpaceUpgradeMarks(ctx, metaColl, "sp-1", map[string]int{ProtoUpgradeKey: 1}))
	_, err = metaColl.UpsertId(ctx, metaBaselineRowId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(metaBaselineVersionKey, a.NewNumberInt(1))
		return v, true, nil
	}))
	require.NoError(t, err)

	upgraded, err := UpgradeBaseline(ctx, db)
	require.NoError(t, err)
	assert.True(t, upgraded)

	qAfter, err := LoadSpaceMaxAddSeq(ctx, metaColl, "sp-1")
	require.NoError(t, err)
	assert.Zero(t, qAfter, "space catch-up watermark q must reset to 0")

	genAfter, err := ReadGeneration(ctx, metaColl, "sp-1")
	require.NoError(t, err)
	assert.Equal(t, gen, genAfter, "space generation epoch must remain unchanged")

	dh, dv, err := LoadSpaceDeletedGate(ctx, metaColl, "sp-1")
	require.NoError(t, err)
	assert.Equal(t, "h-1", dh)
	assert.Equal(t, 3, dv)

	uvAfter, err := LoadSpaceUpgradeMarks(ctx, metaColl, "sp-1")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{ProtoUpgradeKey: 1}, uvAfter)
}

func TestDepth_LocalCapAndInboundBatchSavepointRollback(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "depth-v91.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := NewController(ctx, "obj-depth", db, HandlerReg{
		Name:    "dyn",
		Handler: DefaultHandler{},
		Schema:  schema.Dataset{Dynamic: true},
	})
	require.NoError(t, err)
	ctrl.SetSpaceId("sp-depth")

	a := &anyenc.Arena{}
	require.ErrorIs(t, ctrl.ValidateChange(Change{
		Dataset: "dyn",
		Records: []RecordChange{{
			Id:     "r1",
			Upsert: true,
			Ops:    []Op{{Type: OpSet, Path: []string{"root"}, Payload: buildDeepObject(a, MaxLocalNestingDepth)}},
		}},
	}), ErrInvalidPath)

	// Inside RunBatch: a multi-record change whose second record exceeds 511 levels returns ErrInvalidChange,
	// rolls back its first record cleanly via sub-savepoint, and allows the step to advance cursor instead.
	badCh := Change{
		ObjectId:  "obj-depth",
		Dataset:   "dyn",
		ChangeId:  "ch-bad-batch",
		VersionId: "0002",
		AddSeq:    2,
		Records: []RecordChange{
			{
				Id:     "r-partial",
				Upsert: true,
				Ops:    []Op{{Type: OpSet, Path: []string{"ok"}, Payload: a.NewString("must-rollback")}},
			},
			{
				Id:     "r-deep",
				Upsert: true,
				Ops:    []Op{{Type: OpSet, Path: []string{"nested"}, Payload: buildDeepObject(a, 600)}},
			},
		},
	}
	okCh := Change{
		ObjectId:  "obj-depth",
		Dataset:   "dyn",
		ChangeId:  "ch-ok-batch",
		VersionId: "0003",
		AddSeq:    3,
		Records: []RecordChange{{
			Id:     "r-survivor",
			Upsert: true,
			Ops:    []Op{{Type: OpSet, Path: []string{"ok"}, Payload: a.NewString("kept")}},
		}},
	}

	committed, err := ctrl.RunBatch(ctx, func(step func(BatchStepFn) error) error {
		if serr := step(func(stepCtx context.Context) error {
			_, _, aErr := ctrl.ApplyChangeWithOptions(stepCtx, badCh, ApplyOptions{Cursor: &CursorPos{MaxAddSeq: 2}})
			if errors.Is(aErr, ErrInvalidChange) {
				return ctrl.AdvanceCursor(stepCtx, CursorPos{MaxAddSeq: 2}, nil)
			}
			return aErr
		}); serr != nil {
			return serr
		}
		return step(func(stepCtx context.Context) error {
			_, _, aErr := ctrl.ApplyChangeWithOptions(stepCtx, okCh, ApplyOptions{Cursor: &CursorPos{MaxAddSeq: 3}})
			return aErr
		})
	})
	require.NoError(t, err)
	assert.Equal(t, 2, committed)
	assert.Nil(t, ctrl.Get(ctx, "dyn", "r-partial"), "first record of >511-deep change must be rolled back in RunBatch")
	assert.Nil(t, ctrl.Get(ctx, "dyn", "r-deep"))
	require.NotNil(t, ctrl.Get(ctx, "dyn", "r-survivor"))
	assert.Equal(t, uint64(3), ctrl.MaxAddSeq())
}
