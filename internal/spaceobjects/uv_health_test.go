package spaceobjects

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
)

func TestStoreHealth_LiveMarkedObjectsOfTheSpace(t *testing.T) {
	ctx, store := gateStore(t)
	metaColl, err := store.db.Collection(ctx, crdt.MetaCollectionName)
	require.NoError(t, err)
	write := func(id, sp string, uv map[string]int) {
		require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{ObjectId: id, SpaceId: sp, MaxAddSeq: 1, UpgradeMarks: uv}))
	}
	write("objA", "spaceA", map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion, "zz": 5})
	write("objC", "spaceA", map[string]int{"zz": 3})
	write("objSat", "spaceA", map[string]int{crdt.ProtoUpgradeKey: 0})
	write("objDel", "spaceA", map[string]int{"zz": 1})
	require.NoError(t, crdt.PersistDeletionMark(ctx, metaColl, crdt.DeletionMark{ObjectId: "objDel", SpaceId: "spaceA", ApplySeq: 9}))
	write("objOther", "spaceB", map[string]int{"zz": 1})

	h, err := store.Health(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, h.UpgradeMarkedObjects)
	assert.Equal(t, map[string]int{crdt.ProtoUpgradeKey: crdt.SupportedProtoVersion, "zz": 3}, h.UpgradeMarks)

	oh, err := store.ObjectHealth(ctx, "objOther")
	require.NoError(t, err)
	assert.Empty(t, oh.UpgradeMarks)
	oh, err = store.ObjectHealth(ctx, "objDel")
	require.NoError(t, err)
	assert.Empty(t, oh.UpgradeMarks)
	oh, err = store.ObjectHealth(ctx, "objSat")
	require.NoError(t, err)
	assert.Empty(t, oh.UpgradeMarks)
	oh, err = store.ObjectHealth(ctx, "objC")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"zz": 3}, oh.UpgradeMarks)
}

func TestStoreSweep_LoadsFormatMarkedObjects(t *testing.T) {
	ctx, s, _ := reindexStore(t)
	metaColl, err := s.metaCollection(ctx)
	require.NoError(t, err)
	write := func(id string, uv map[string]int) {
		require.NoError(t, crdt.WriteMetaRow(ctx, metaColl, crdt.MetaWrite{
			ObjectId: id, SpaceId: "spaceA", MaxAddSeq: 1, MaxApplySeq: 1,
			HandlerVersions: map[string]int{reindexNotes: 1}, UpgradeMarks: uv,
		}))
	}
	write("fv-marked", map[string]int{reindexNotes: 1})
	write("fv-current", map[string]int{reindexNotes: 2})
	write("proto-marked", map[string]int{crdt.ProtoUpgradeKey: 0})
	s.systemRegs = []crdt.HandlerReg{{
		Name: reindexNotes, Version: 1, FormatVersion: 2, Handler: crdt.DefaultHandler{},
		Schema: schema.Dataset{Dynamic: true},
	}}

	var mu sync.Mutex
	var loaded []string
	_ = s.cache.Close(context.Background())
	s.cache = stubCache(func(_ context.Context, id string) (*object.Object, error) {
		mu.Lock()
		loaded = append(loaded, id)
		mu.Unlock()
		return nil, fmt.Errorf("load stub %s", id)
	})
	t.Cleanup(func() {
		s.stopSweep()
		_ = s.cache.Close(context.Background())
	})
	defer swapSweepPacing(time.Millisecond)()
	s.StartReindexSweep()

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(loaded) >= 2
	}, 5*time.Second, 10*time.Millisecond)
	mu.Lock()
	got := slices.Clone(loaded)
	mu.Unlock()
	slices.Sort(got)
	assert.Equal(t, []string{"fv-marked", "proto-marked"}, got)
}

func TestStoreRegs_CarryDeclaredVersioning(t *testing.T) {
	m := testModule()
	m.FormatVersion = 1
	m.New = func(inst handler.ModuleInstance) handler.Dataset {
		return handler.Dataset{Handler: blocksHandler{inst: inst}, Schema: handler.Schema{Dynamic: true}, FormatVersion: 3}
	}
	reg, err := moduleReg(m, handler.ModuleInstance{Collection: "zz_c", Key: "c", TypeId: "zz"})
	require.NoError(t, err)
	assert.Equal(t, 3, reg.FormatVersion)

	norm := func(ch *crdt.Change) (crdt.Change, bool) { return *ch, false }
	typ := handler.Type{Id: "zt", Name: "ZT", Datasets: []handler.Dataset{{
		Name: "zt_notes", Schema: handler.Schema{Dynamic: true}, FormatVersion: 2, NormalizeChange: norm,
	}}}
	require.NoError(t, ValidateExternalTypes([]handler.Type{typ}))
	ctx := context.Background()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "regs.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", ExtTypes: []handler.Type{typ}})
	t.Cleanup(func() { _ = store.Close() })
	regs, _, err := store.buildRegs()
	require.NoError(t, err)
	var found bool
	for _, r := range regs {
		if r.Name == "zt_notes" {
			found = true
			assert.Equal(t, 2, r.FormatVersion)
			assert.NotNil(t, r.NormalizeChange)
		}
	}
	assert.True(t, found)
}

func TestStoreModuleReg_NegativeFormatVersion(t *testing.T) {
	ctx := context.Background()
	negModule := func(neg func(inst handler.ModuleInstance) bool) handler.Module {
		m := testModule()
		m.New = func(inst handler.ModuleInstance) handler.Dataset {
			d := handler.Dataset{Handler: blocksHandler{inst: inst}, Schema: handler.Schema{Dynamic: true}}
			if neg(inst) {
				d.FormatVersion = -1
			}
			return d
		}
		return m
	}

	err := ValidateExternalModules(nil, []handler.Module{negModule(func(handler.ModuleInstance) bool { return true })})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "canonical instance: negative FormatVersion -1")

	err = ValidateExternalModules(nil, []handler.Module{negModule(func(inst handler.ModuleInstance) bool { return !inst.Canonical })})
	require.Error(t, err)

	onlyDoc := negModule(func(inst handler.ModuleInstance) bool { return inst.TypeId == "doc" })
	require.NoError(t, ValidateExternalTypes([]handler.Type{docType()}))
	require.NoError(t, ValidateExternalModules([]handler.Type{docType()}, []handler.Module{onlyDoc}))

	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "neg.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA", ExtTypes: []handler.Type{docType()}, Modules: []handler.Module{onlyDoc}})
	t.Cleanup(func() { _ = store.Close() })
	regs, _, err := store.buildRegs()
	require.NoError(t, err)
	names := map[string]bool{}
	for _, r := range regs {
		names[r.Name] = true
	}
	assert.False(t, names["doc_summary"])
	assert.True(t, names["blocks_shared"])

	_, regErr := store.instanceReg(types.CompiledDataset{Name: "doc_notes", Key: "notes", Module: "blocks", TypeId: "doc"})
	snap := store.resolveCatalog(map[string]*types.CompiledType{"doc": {Datasets: []types.CompiledDataset{
		{Name: "doc_notes", Key: "notes", Module: "blocks", TypeId: "doc"},
	}}})
	_, inSnap := snap.regs["doc_notes"]
	require.Error(t, regErr)
	assert.False(t, inSnap)
}
