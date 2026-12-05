package crdt

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// PersistMeta on a fresh store writes id and q always, as only when above 0, sp and hv only when non-empty.
func TestMetaRow_PersistMetaFreshRow(t *testing.T) {
	tests := []struct {
		name string
		meta objectMeta
		want string
	}{
		{"all fields", objectMeta{5, 9, map[string]int{"blocks": 2, "chat": 1}, "spaceA"},
			`{"id":"o1","q":5,"as":9,"sp":"spaceA","hv":{"blocks":2,"chat":1}}`},
		{"no space", objectMeta{5, 9, map[string]int{"blocks": 2}, ""},
			`{"id":"o1","q":5,"as":9,"hv":{"blocks":2}}`},
		{"nil versions", objectMeta{5, 9, nil, "spaceA"},
			`{"id":"o1","q":5,"as":9,"sp":"spaceA"}`},
		{"empty versions", objectMeta{5, 9, map[string]int{}, "spaceA"},
			`{"id":"o1","q":5,"as":9,"sp":"spaceA"}`},
		{"zero applySeq", objectMeta{5, 0, nil, "spaceA"},
			`{"id":"o1","q":5,"sp":"spaceA"}`},
		{"all zero", objectMeta{},
			`{"id":"o1","q":0}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, coll := openMetaColl(t)
			persistObjectMeta(t, coll, "o1", tc.meta)
			assertMetaRow(t, coll, "o1", tc.want)
		})
	}
}

// Every key the writers produce has a fixed anyenc kind.
func TestMetaRow_ValueKinds(t *testing.T) {
	db, coll := openMetaColl(t)
	persistObjectMeta(t, coll, "obj1", objectMeta{5, 9, map[string]int{"blocks": 1}, "spaceA"})
	ctrl := newMetaController(t, db, "obj1", "spaceA")
	require.NoError(t, ctrl.ResetForReindex(ctx, []LocalLeaf{{Dataset: testDS, RecordId: "r1", Path: []string{"pinned"}, Value: leafValue(t, "true")}}))
	require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "obj1", SpaceId: "spaceA", ApplySeq: 10}))
	assert.Equal(t, map[string]string{
		"id": "string", "q": "number", "as": "number", "sp": "string",
		"hv": "object", "rp": "bool", "del": "bool",
	}, metaRowKinds(t, coll, "obj1"))

	require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "spaceA", 100))
	require.NoError(t, PersistSpaceDeletedGate(ctx, coll, "spaceA", SpaceDeletedGate{Head: "h1", Version: 2}))
	_, err := LoadOrInitGeneration(ctx, coll, "spaceA")
	require.NoError(t, err)
	require.NoError(t, BackfillApplySeq(ctx, coll, "spaceA"))
	assert.Equal(t, map[string]string{
		"id": "string", "q": "number", "dh": "string", "dv": "number",
		"gen": "string", "asbf": "bool",
	}, metaRowKinds(t, coll, SpaceMetaKey("spaceA")))
}

// PersistMeta over its row: q follows the argument down too, as only rises, empty sp/hv arguments keep the stored ones, non-empty hv replaces whole.
func TestMetaRow_PersistMetaOverExistingRow(t *testing.T) {
	_, coll := openMetaColl(t)
	persistObjectMeta(t, coll, "o1", objectMeta{10, 20, map[string]int{"blocks": 1, "chat": 1}, "spaceA"})
	assertMetaRow(t, coll, "o1", `{"id":"o1","q":10,"as":20,"sp":"spaceA","hv":{"blocks":1,"chat":1}}`)

	persistObjectMeta(t, coll, "o1", objectMeta{4, 15, map[string]int{"blocks": 2}, ""})
	assertMetaRow(t, coll, "o1", `{"id":"o1","q":4,"as":20,"sp":"spaceA","hv":{"blocks":2}}`)

	persistObjectMeta(t, coll, "o1", objectMeta{6, 30, nil, "spaceB"})
	assertMetaRow(t, coll, "o1", `{"id":"o1","q":6,"as":30,"sp":"spaceB","hv":{"blocks":2}}`)

	persistObjectMeta(t, coll, "o1", objectMeta{0, 0, map[string]int{}, ""})
	assertMetaRow(t, coll, "o1", `{"id":"o1","q":0,"as":30,"sp":"spaceB","hv":{"blocks":2}}`)
}

// An apply persists the controller's watermarks, its space and exactly its registered versions; Controller.PersistMeta writes the same row.
func TestMetaRow_ApplyPersistsRow(t *testing.T) {
	arena := &anyenc.Arena{}
	upsert := func(version VersionId, recordId string, addSeq uint64) Change {
		ch := makeUpsert(version, recordId, Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"name": "hi"})})
		ch.AddSeq = addSeq
		return ch
	}

	t.Run("scoped with allocator", func(t *testing.T) {
		db, coll := openMetaColl(t)
		insertMetaRows(t, coll, `{"id":"obj1","q":3,"as":4,"sp":"spaceA","hv":{"blocks":1,"gone":4}}`)
		ctrl := newMetaController(t, db, "obj1", "spaceA")
		ctrl.SetApplySeqAllocator(seedFromMeta(coll, "spaceA"))

		require.NoError(t, ctrl.ApplyChange(ctx, upsert("v1", "r1", 7)))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":7,"as":5,"sp":"spaceA","hv":{"blocks":2}}`)

		// A lower AddSeq keeps q; as still advances.
		require.NoError(t, ctrl.ApplyChange(ctx, upsert("v2", "r2", 2)))
		want := `{"id":"obj1","q":7,"as":6,"sp":"spaceA","hv":{"blocks":2}}`
		assertMetaRow(t, coll, "obj1", want)

		_, other := openMetaColl(t)
		require.NoError(t, ctrl.PersistMeta(ctx, other))
		assertMetaRow(t, other, "obj1", want)
	})

	t.Run("unscoped without allocator", func(t *testing.T) {
		db, coll := openMetaColl(t)
		ctrl := newMetaController(t, db, "obj1", "")
		require.NoError(t, ctrl.ApplyChange(ctx, upsert("v1", "r1", 7)))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":7,"hv":{"blocks":2}}`)
	})

	const before = `{"id":"obj1","q":3,"as":4,"sp":"spaceA","hv":{"blocks":1}}`
	t.Run("failed apply writes nothing", func(t *testing.T) {
		db, coll := openMetaColl(t)
		insertMetaRows(t, coll, before)
		ctrl := newMetaController(t, db, "obj1", "spaceA")
		ctrl.SetApplySeqAllocator(seedFromMeta(coll, "spaceA"))
		ctrl.SetApplyHook(func(context.Context, *Change, []string, *ApplyResult) error { return errors.New("refused") })
		require.Error(t, ctrl.ApplyChange(ctx, upsert("v1", "r1", 7)))
		assertMetaRow(t, coll, "obj1", before)
	})

	t.Run("caller's tx rollback discards the row", func(t *testing.T) {
		db, coll := openMetaColl(t)
		insertMetaRows(t, coll, before)
		ctrl := newMetaController(t, db, "obj1", "spaceA")
		tx, err := db.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, ctrl.ApplyChange(tx.Context(), upsert("v1", "r1", 7)))
		rowInTx, _, err := ReadMetaRow(tx.Context(), coll, "obj1")
		inTx := rowInTx.MaxAddSeq
		require.NoError(t, err)
		require.Equal(t, uint64(7), inTx, "the apply wrote the row inside the caller's tx")
		require.NoError(t, tx.Rollback())
		assertMetaRow(t, coll, "obj1", before)
	})
}

// PersistDeletionMark sets del, as and sp unconditionally and keeps the rest; a later PersistMeta keeps del and the higher as.
func TestMetaRow_DeletionMark(t *testing.T) {
	t.Run("no row yet", func(t *testing.T) {
		_, coll := openMetaColl(t)
		require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "o1", SpaceId: "spaceA", ApplySeq: 9}))
		assertMetaRow(t, coll, "o1", `{"id":"o1","del":true,"as":9,"sp":"spaceA"}`)
	})

	t.Run("object row then persist", func(t *testing.T) {
		_, coll := openMetaColl(t)
		persistObjectMeta(t, coll, "o1", objectMeta{5, 5, map[string]int{"ds": 3}, "spaceA"})
		require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "o1", SpaceId: "spaceA", ApplySeq: 9}))
		assertMetaRow(t, coll, "o1", `{"id":"o1","q":5,"as":9,"sp":"spaceA","hv":{"ds":3},"del":true}`)

		persistObjectMeta(t, coll, "o1", objectMeta{7, 4, map[string]int{"ds": 4}, "spaceA"})
		assertMetaRow(t, coll, "o1", `{"id":"o1","q":7,"as":9,"sp":"spaceA","hv":{"ds":4},"del":true}`)
	})

	t.Run("lower seq and other space overwrite", func(t *testing.T) {
		_, coll := openMetaColl(t)
		persistObjectMeta(t, coll, "o1", objectMeta{5, 20, nil, "spaceA"})
		require.NoError(t, PersistDeletionMark(ctx, coll, DeletionMark{ObjectId: "o1", SpaceId: "spaceB", ApplySeq: 3}))
		assertMetaRow(t, coll, "o1", `{"id":"o1","q":5,"as":3,"sp":"spaceB","del":true}`)
	})
}

// ResetForReindex rewinds q, marks rp, and writes _reindex_local; a replayed apply stamps touched versions and keeps rp; PersistVersions clears rp and _reindex_local.
func TestMetaRow_ReindexSequence(t *testing.T) {
	arena := &anyenc.Arena{}
	leaves := []LocalLeaf{
		{Dataset: testDS, RecordId: "r1", Path: []string{"pinned"}, Value: leafValue(t, "true")},
		{Dataset: "objects", RecordId: "obj1", Path: []string{"typeA", "pLocal"}, Value: leafValue(t, "7")},
	}

	t.Run("stale row", func(t *testing.T) {
		db, coll := openMetaColl(t)
		persistObjectMeta(t, coll, "obj1", objectMeta{55, 55, map[string]int{"blocks": 1, "gone": 3}, "spaceA"})
		ctrl := newMetaController(t, db, "obj1", "spaceA")
		ctrl.SetApplySeqAllocator(seedFromMeta(coll, "spaceA"))

		require.NoError(t, ctrl.ResetForReindex(ctx, leaves))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":0,"as":55,"sp":"spaceA","hv":{"blocks":1,"gone":3},"rp":true}`)
		gotLeaves, err := ReadReindexLocalLeaves(ctx, db, "obj1")
		require.NoError(t, err)
		assert.Equal(t, leaves, gotLeaves)

		ch := makeUpsert("v1", "r1", Op{Type: OpSet, Payload: recordPayload(arena, map[string]any{"name": "hi"})})
		ch.AddSeq = 3
		require.NoError(t, ctrl.ApplyChange(ctx, ch))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":3,"as":56,"sp":"spaceA","hv":{"blocks":2},"rp":true}`)

		require.NoError(t, ctrl.PersistVersions(ctx))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":3,"as":56,"sp":"spaceA","hv":{"blocks":2}}`)
		gotLeaves, err = ReadReindexLocalLeaves(ctx, db, "obj1")
		require.NoError(t, err)
		assert.Empty(t, gotLeaves)
	})

	t.Run("no row, no space, no leaves", func(t *testing.T) {
		db, coll := openMetaColl(t)
		ctrl := newMetaController(t, db, "obj1", "")
		require.NoError(t, ctrl.ResetForReindex(ctx, nil))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":0,"rp":true}`)
		_, err := db.OpenCollection(ctx, ReindexLocalCollectionName)
		assert.ErrorIs(t, err, anystore.ErrCollectionNotFound)

		require.NoError(t, ctrl.PersistVersions(ctx))
		assertMetaRow(t, coll, "obj1", `{"id":"obj1","q":0}`)
	})
}

// The space row's writers each touch only their own keys, in any order.
func TestMetaRow_SpaceRowWriters(t *testing.T) {
	assert.Equal(t, "space:s1", SpaceMetaKey("s1"))

	t.Run("each writer alone", func(t *testing.T) {
		_, coll := openMetaColl(t)
		require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "s1", 100))
		assertMetaRow(t, coll, "space:s1", `{"id":"space:s1","q":100}`)

		require.NoError(t, PersistSpaceDeletedGate(ctx, coll, "s2", SpaceDeletedGate{Head: "h1", Version: 2}))
		assertMetaRow(t, coll, "space:s2", `{"id":"space:s2","dh":"h1","dv":2}`)

		gen, err := LoadOrInitGeneration(ctx, coll, "s3")
		require.NoError(t, err)
		assert.Regexp(t, `^[0-9a-f]{24}$`, gen)
		assertMetaRow(t, coll, "space:s3", fmt.Sprintf(`{"id":"space:s3","gen":%q}`, gen))

		require.NoError(t, BackfillApplySeq(ctx, coll, "s4"))
		assertMetaRow(t, coll, "space:s4", `{"id":"space:s4","asbf":true}`)

		assert.Equal(t, []string{"space:s1", "space:s2", "space:s3", "space:s4"}, metaRowIds(t, coll))
	})

	type step func(t *testing.T, coll anystore.Collection)
	q := func(t *testing.T, coll anystore.Collection) {
		require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "sA", 100))
	}
	gate := func(t *testing.T, coll anystore.Collection) {
		require.NoError(t, PersistSpaceDeletedGate(ctx, coll, "sA", SpaceDeletedGate{Head: "h1", Version: 2}))
	}
	gen := func(t *testing.T, coll anystore.Collection) {
		_, err := LoadOrInitGeneration(ctx, coll, "sA")
		require.NoError(t, err)
	}
	backfill := func(t *testing.T, coll anystore.Collection) {
		require.NoError(t, BackfillApplySeq(ctx, coll, "sA"))
	}
	orders := []struct {
		name  string
		steps []step
		flag  bool
	}{
		{"gen, q, gate", []step{gen, q, gate}, false},
		{"gate, q, gen", []step{gate, q, gen}, false},
		{"q, gate, gen", []step{q, gate, gen}, false},
		{"q, backfill, gate, gen", []step{q, backfill, gate, gen}, true},
		{"backfill, gen, gate, q", []step{backfill, gen, gate, q}, true},
	}
	for _, tc := range orders {
		t.Run(tc.name, func(t *testing.T) {
			_, coll := openMetaColl(t)
			for _, s := range tc.steps {
				s(t, coll)
			}
			g, err := LoadOrInitGeneration(ctx, coll, "sA")
			require.NoError(t, err)
			flag := ""
			if tc.flag {
				flag = `,"asbf":true`
			}
			assertMetaRow(t, coll, "space:sA", fmt.Sprintf(`{"id":"space:sA","q":100,"dh":"h1","dv":2,"gen":%q%s}`, g, flag))
		})
	}

	t.Run("overwrites", func(t *testing.T) {
		_, coll := openMetaColl(t)
		q(t, coll)
		gate(t, coll)
		require.NoError(t, PersistSpaceMaxAddSeq(ctx, coll, "sA", 50))
		require.NoError(t, PersistSpaceDeletedGate(ctx, coll, "sA", SpaceDeletedGate{Head: "", Version: 0}))
		assertMetaRow(t, coll, "space:sA", `{"id":"space:sA","q":50,"dh":"","dv":0}`)
	})
}

// BackfillApplySeq copies q (>0) into as on the space's rows without as, then sets asbf; with asbf set it writes nothing.
func TestMetaRow_BackfillFlagRow(t *testing.T) {
	f := openMetaFixture(t,
		`{"id":"old1","sp":"s","q":5}`,
		`{"id":"zero","sp":"s","q":0}`,
		`{"id":"noq","sp":"s"}`,
		`{"id":"nullas","sp":"s","q":6,"as":null}`,
		`{"id":"new1","sp":"s","q":3,"as":12}`,
		`{"id":"other","sp":"t","q":7}`,
		`{"id":"unscoped","q":8}`,
		`{"id":"space:s","q":40,"gen":"g-1"}`,
	)
	require.NoError(t, BackfillApplySeq(ctx, f.coll, "s"))

	want := map[string]string{
		"old1":     `{"id":"old1","sp":"s","q":5,"as":5}`,
		"zero":     `{"id":"zero","sp":"s","q":0}`,
		"noq":      `{"id":"noq","sp":"s"}`,
		"nullas":   `{"id":"nullas","sp":"s","q":6,"as":null}`,
		"new1":     `{"id":"new1","sp":"s","q":3,"as":12}`,
		"other":    `{"id":"other","sp":"t","q":7}`,
		"unscoped": `{"id":"unscoped","q":8}`,
		"space:s":  `{"id":"space:s","q":40,"gen":"g-1","asbf":true}`,
	}
	for id, doc := range want {
		assertMetaRow(t, f.coll, id, doc)
	}

	insertMetaRows(t, f.coll, `{"id":"late","sp":"s","q":4}`)
	require.NoError(t, BackfillApplySeq(ctx, f.coll, "s"))
	assertMetaRow(t, f.coll, "late", `{"id":"late","sp":"s","q":4}`)
	assertMetaRow(t, f.coll, "space:s", want["space:s"])
}

// Every writer keeps the keys it does not write, unknown ones included.
func TestMetaRow_WritersKeepOtherKeys(t *testing.T) {
	const extra = `"zz":"keep","zo":{"a":[1,"x"]}`
	reset := func(t *testing.T, f metaFixture) {
		require.NoError(t, newMetaController(t, f.db, "obj1", "spaceA").ResetForReindex(ctx, nil))
	}
	tests := []struct {
		name  string
		seed  string
		write func(t *testing.T, f metaFixture)
		id    string
		want  string
	}{
		{
			name: "PersistMeta",
			seed: `{"id":"obj1","q":1,"as":2,"sp":"spaceA",` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				persistObjectMeta(t, f.coll, "obj1", objectMeta{3, 4, map[string]int{"blocks": 2}, "spaceA"})
			},
			id:   "obj1",
			want: `{"id":"obj1","q":3,"as":4,"sp":"spaceA","hv":{"blocks":2},` + extra + `}`,
		},
		{
			name: "PersistMeta over del and rl",
			seed: `{"id":"obj1","q":1,"sp":"spaceA","del":true,"rl":[]}`,
			write: func(t *testing.T, f metaFixture) {
				persistObjectMeta(t, f.coll, "obj1", objectMeta{3, 4, nil, "spaceA"})
			},
			id:   "obj1",
			want: `{"id":"obj1","q":3,"as":4,"sp":"spaceA","del":true,"rl":[]}`,
		},
		{
			name: "PersistDeletionMark",
			seed: `{"id":"obj1","q":1,"as":2,"sp":"spaceA","hv":{"blocks":1},` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				require.NoError(t, PersistDeletionMark(ctx, f.coll, DeletionMark{ObjectId: "obj1", SpaceId: "spaceA", ApplySeq: 9}))
			},
			id:   "obj1",
			want: `{"id":"obj1","q":1,"as":9,"sp":"spaceA","hv":{"blocks":1},"del":true,` + extra + `}`,
		},
		{
			name:  "ResetForReindex",
			seed:  `{"id":"obj1","q":1,"as":2,"sp":"spaceA","hv":{"blocks":1},` + extra + `}`,
			write: reset,
			id:    "obj1",
			want:  `{"id":"obj1","q":0,"as":2,"sp":"spaceA","hv":{"blocks":1},"rp":true,` + extra + `}`,
		},
		{
			name: "PersistVersions",
			seed: `{"id":"obj1","q":1,"as":2,"sp":"spaceA","hv":{"blocks":1},` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				reset(t, f)
				require.NoError(t, newMetaController(t, f.db, "obj1", "spaceA").PersistVersions(ctx))
			},
			id:   "obj1",
			want: `{"id":"obj1","q":0,"as":2,"sp":"spaceA",` + extra + `}`,
		},
		{
			name: "ApplyChange",
			seed: `{"id":"obj1","q":1,"as":2,"sp":"spaceA","del":true,"rl":[],` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				ch := makeUpsert("v1", "r1", Op{Type: OpSet, Payload: recordPayload(&anyenc.Arena{}, map[string]any{"name": "hi"})})
				ch.AddSeq = 7
				require.NoError(t, newMetaController(t, f.db, "obj1", "spaceA").ApplyChange(ctx, ch))
			},
			id:   "obj1",
			want: `{"id":"obj1","q":7,"as":2,"sp":"spaceA","hv":{"blocks":2},"del":true,"rl":[],` + extra + `}`,
		},
		{
			name: "PersistSpaceMaxAddSeq",
			seed: `{"id":"space:spaceA","dh":"h0","dv":1,"gen":"g-1","asbf":true,` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				require.NoError(t, PersistSpaceMaxAddSeq(ctx, f.coll, "spaceA", 100))
			},
			id:   "space:spaceA",
			want: `{"id":"space:spaceA","q":100,"dh":"h0","dv":1,"gen":"g-1","asbf":true,` + extra + `}`,
		},
		{
			name: "PersistSpaceDeletedGate",
			seed: `{"id":"space:spaceA","q":100,"gen":"g-1","asbf":true,` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				require.NoError(t, PersistSpaceDeletedGate(ctx, f.coll, "spaceA", SpaceDeletedGate{Head: "h1", Version: 2}))
			},
			id:   "space:spaceA",
			want: `{"id":"space:spaceA","q":100,"dh":"h1","dv":2,"gen":"g-1","asbf":true,` + extra + `}`,
		},
		{
			name: "LoadOrInitGeneration with gen",
			seed: `{"id":"space:spaceA","q":100,"gen":"g-1",` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				g, err := LoadOrInitGeneration(ctx, f.coll, "spaceA")
				require.NoError(t, err)
				assert.Equal(t, "g-1", g)
			},
			id:   "space:spaceA",
			want: `{"id":"space:spaceA","q":100,"gen":"g-1",` + extra + `}`,
		},
		{
			name: "BackfillApplySeq",
			seed: `{"id":"space:spaceA","q":100,"gen":"g-1",` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				require.NoError(t, BackfillApplySeq(ctx, f.coll, "spaceA"))
			},
			id:   "space:spaceA",
			want: `{"id":"space:spaceA","q":100,"gen":"g-1","asbf":true,` + extra + `}`,
		},
		{
			name: "BackfillApplySeq legacy row",
			seed: `{"id":"old","sp":"spaceA","q":5,` + extra + `}`,
			write: func(t *testing.T, f metaFixture) {
				require.NoError(t, BackfillApplySeq(ctx, f.coll, "spaceA"))
			},
			id:   "old",
			want: `{"id":"old","sp":"spaceA","q":5,"as":5,` + extra + `}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := openMetaFixture(t, tc.seed)
			tc.write(t, f)
			assertMetaRow(t, f.coll, tc.id, tc.want)
		})
	}

	t.Run("LoadOrInitGeneration mints", func(t *testing.T) {
		f := openMetaFixture(t, `{"id":"space:spaceA","q":100,`+extra+`}`)
		g, err := LoadOrInitGeneration(ctx, f.coll, "spaceA")
		require.NoError(t, err)
		assertMetaRow(t, f.coll, "space:spaceA", fmt.Sprintf(`{"id":"space:spaceA","q":100,"gen":%q,`+extra+`}`, g))
	})
}

// PurgeSpaceMeta deletes the space's scoped rows, the listed ids and the space row, nothing else.
func TestMetaRow_PurgeSpaceMeta(t *testing.T) {
	f := openMetaFixture(t,
		`{"id":"a-live","q":1,"as":1,"sp":"spaceA","hv":{"blocks":1}}`,
		`{"id":"a-deleted","as":2,"sp":"spaceA","del":true}`,
		`{"id":"a-reindex","q":0,"sp":"spaceA","rl":[]}`,
		`{"id":"a-unknown","sp":"spaceA","zz":1}`,
		`{"id":"a-legacy","q":3}`,
		`{"id":"unscoped","q":4}`,
		`{"id":"b-live","q":1,"as":1,"sp":"spaceB"}`,
		`{"id":"space:spaceA","q":10,"gen":"g","dh":"h","dv":1,"asbf":true}`,
		`{"id":"space:spaceB","q":10}`,
	)
	require.NoError(t, PurgeSpaceMeta(ctx, f.coll, "spaceA", []string{"a-legacy", "never-existed"}))
	assert.Equal(t, []string{"b-live", "space:spaceB", "unscoped"}, metaRowIds(t, f.coll))
}

// EnsureMetaIndexes installs exactly the three sparse space indexes.
func TestMetaRow_Indexes(t *testing.T) {
	_, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))
	type info struct {
		Name   string
		Fields []string
		Unique bool
		Sparse bool
	}
	var got []info
	for _, idx := range coll.GetIndexes() {
		i := idx.Info()
		got = append(got, info{i.Name, i.Fields, i.Unique, i.Sparse})
	}
	sort.Slice(got, func(i, j int) bool { return got[i].Name < got[j].Name })
	assert.Equal(t, []info{
		{"idx__meta_sp", []string{"sp"}, false, true},
		{"idx__meta_sp_as", []string{"sp", "as"}, false, true},
		{"idx__meta_sp_q", []string{"sp", "q"}, false, true},
	}, got)
}
