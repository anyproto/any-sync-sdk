package crdt

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metaLoaderRows are hand-built object rows in spaceA and spaceB plus the spaceA space row.
var metaLoaderRows = []string{
	`{"id":"full","q":5,"as":9,"sp":"spaceA","hv":{"blocks":1,"chat":1}}`,
	`{"id":"noHv","q":5,"as":10,"sp":"spaceA"}`,
	`{"id":"noAs","q":5,"sp":"spaceA","hv":{"blocks":2}}`,
	`{"id":"noSp","q":5,"as":14,"hv":{"blocks":2}}`,
	`{"id":"reindex","q":0,"as":11,"sp":"spaceA","hv":{"blocks":1},"rl":[{"d":"blocks","r":"r1","p":["pinned"],"v":true}]}`,
	`{"id":"deleted","q":5,"as":12,"sp":"spaceA","hv":{"blocks":2},"del":true}`,
	`{"id":"delOnly","del":true,"as":13,"sp":"spaceA"}`,
	`{"id":"otherSp","q":5,"as":20,"sp":"spaceB","hv":{"blocks":2}}`,
	`{"id":"space:spaceA","q":100,"dh":"h1","dv":2,"gen":"g-1","asbf":true}`,
}

// objectLoad is what the per-object loaders return for one row.
type objectLoad struct {
	addSeq   uint64
	applySeq uint64
	versions map[string]int
	stale    []string
	pending  bool
	leaves   []LocalLeaf
	// MetaOwnership; not checked when the row is absent.
	sp      string
	deleted bool
	// MetaStatus in spaceA.
	exists        bool
	existsDeleted bool
}

// assertObjectLoad runs every per-object loader on id and compares with want.
func assertObjectLoad(t *testing.T, f metaFixture, id string, want objectLoad) {
	t.Helper()
	row, _, err := ReadMetaRow(ctx, f.coll, id)
	addSeq, applySeq, versions := row.MaxAddSeq, row.MaxApplySeq, row.HandlerVersions
	require.NoError(t, err)
	assert.Equal(t, want.addSeq, addSeq, "LoadMeta addSeq")
	assert.Equal(t, want.applySeq, applySeq, "LoadMeta applySeq")
	assertVersions(t, want.versions, versions, "LoadMeta versions")

	ctrl := newMetaController(t, f.db, id, "spaceA")
	stored, err := ctrl.LoadAndSeedMeta(ctx, f.coll)
	require.NoError(t, err)
	assertVersions(t, want.versions, stored, "LoadAndSeedMeta versions")
	assert.Equal(t, want.addSeq, ctrl.MaxAddSeq(), "MaxAddSeq")
	assert.Equal(t, want.applySeq, seededApplySeq(ctrl), "seeded applySeq")
	assert.Equal(t, map[string]int{testDS: metaTestBlocksVersion}, ctrl.HandlerVersions(), "HandlerVersions")
	assert.Equal(t, want.stale, ctrl.StaleDatasets(), "StaleDatasets")
	assert.Equal(t, want.pending, ctrl.ReindexPending(), "ReindexPending")
	if len(want.leaves) == 0 {
		assert.Empty(t, ctrl.ReindexLocalLeaves(), "ReindexLocalLeaves")
	} else {
		assert.Equal(t, want.leaves, ctrl.ReindexLocalLeaves(), "ReindexLocalLeaves")
	}

	if v := storedMetaRow(t, f.coll, id); v != nil {
		sp, deleted := MetaOwnership(v)
		assert.Equal(t, want.sp, sp, "MetaOwnership spaceId")
		assert.Equal(t, want.deleted, deleted, "MetaOwnership deleted")
	}
	exists, deleted, err := MetaStatus(ctx, f.coll, id, "spaceA")
	require.NoError(t, err)
	assert.Equal(t, want.exists, exists, "MetaStatus exists")
	assert.Equal(t, want.existsDeleted, deleted, "MetaStatus deleted")
}

// Each per-object loader's answer for hand-built rows of every shape.
func TestMetaRow_ObjectLoaders(t *testing.T) {
	f := openMetaFixture(t, metaLoaderRows...)
	pinned := []LocalLeaf{{Dataset: testDS, RecordId: "r1", Path: []string{"pinned"}, Value: leafValue(t, "true")}}
	tests := []struct {
		id   string
		want objectLoad
	}{
		{"full", objectLoad{addSeq: 5, applySeq: 9, versions: map[string]int{"blocks": 1, "chat": 1}, stale: []string{"blocks"},
			sp: "spaceA", exists: true}},
		{"noHv", objectLoad{addSeq: 5, applySeq: 10, sp: "spaceA", exists: true}},
		{"noAs", objectLoad{addSeq: 5, versions: map[string]int{"blocks": 2}, sp: "spaceA", exists: true}},
		{"noSp", objectLoad{addSeq: 5, applySeq: 14, versions: map[string]int{"blocks": 2}}},
		{"reindex", objectLoad{applySeq: 11, versions: map[string]int{"blocks": 1}, stale: []string{"blocks"},
			pending: true, leaves: pinned, sp: "spaceA", exists: true}},
		{"deleted", objectLoad{addSeq: 5, applySeq: 12, versions: map[string]int{"blocks": 2},
			sp: "spaceA", deleted: true, exists: true, existsDeleted: true}},
		{"delOnly", objectLoad{applySeq: 13, sp: "spaceA", deleted: true, exists: true, existsDeleted: true}},
		{"otherSp", objectLoad{addSeq: 5, applySeq: 20, versions: map[string]int{"blocks": 2}, sp: "spaceB"}},
		{"missing", objectLoad{}},
	}
	for _, tc := range tests {
		t.Run(tc.id, func(t *testing.T) {
			assertObjectLoad(t, f, tc.id, tc.want)
		})
	}

	t.Run("space row", func(t *testing.T) {
		sp, deleted := MetaOwnership(storedMetaRow(t, f.coll, SpaceMetaKey("spaceA")))
		assert.Equal(t, "", sp)
		assert.False(t, deleted)
		exists, _, err := MetaStatus(ctx, f.coll, SpaceMetaKey("spaceA"), "spaceA")
		require.NoError(t, err)
		assert.False(t, exists)
	})

	t.Run("StaleObjects", func(t *testing.T) {
		ids, err := StaleObjects(ctx, f.coll, "spaceA", map[string]int{testDS: metaTestBlocksVersion})
		require.NoError(t, err)
		slices.Sort(ids)
		assert.Equal(t, []string{"full", "reindex"}, ids)
	})
}

// Loaders read a wrong-kind key as absent (numbers truncate, non-true del is false) and any rl value as a pending rebuild.
func TestMetaRow_LoadersTolerateOddKinds(t *testing.T) {
	f := openMetaFixture(t,
		`{"id":"strNums","q":"5","as":"9","sp":"spaceA","hv":{"blocks":"2","chat":3}}`,
		`{"id":"floats","q":7.9,"as":8.5,"sp":"spaceA"}`,
		`{"id":"hvArray","q":1,"hv":[1,2],"sp":5,"del":"yes"}`,
		`{"id":"hvEmpty","q":1,"sp":"spaceA","hv":{}}`,
		`{"id":"delFalse","q":1,"sp":"spaceA","del":false}`,
		`{"id":"rlNull","q":0,"sp":"spaceA","rl":null}`,
		`{"id":"rlEmpty","q":0,"sp":"spaceA","rl":[]}`,
		`{"id":"rlObject","q":0,"sp":"spaceA","rl":{"d":"blocks"}}`,
		`{"id":"rlOdd","q":0,"sp":"spaceA","rl":[`+
			`{"d":"blocks","r":"r1","v":1},`+
			`{"d":"blocks","r":"r2","p":["x"]},`+
			`{"d":5,"r":null,"p":["a",7],"v":"s"},`+
			`{"d":"blocks","r":"r4","p":["y"],"v":null},`+
			`"junk"]}`,
	)
	tests := []struct {
		id   string
		want objectLoad
	}{
		{"strNums", objectLoad{versions: map[string]int{"chat": 3}, sp: "spaceA", exists: true}},
		{"floats", objectLoad{addSeq: 7, applySeq: 8, sp: "spaceA", exists: true}},
		{"hvArray", objectLoad{addSeq: 1}},
		{"hvEmpty", objectLoad{addSeq: 1, sp: "spaceA", exists: true}},
		{"delFalse", objectLoad{addSeq: 1, sp: "spaceA", exists: true}},
		{"rlNull", objectLoad{pending: true, sp: "spaceA", exists: true}},
		{"rlEmpty", objectLoad{pending: true, sp: "spaceA", exists: true}},
		{"rlObject", objectLoad{pending: true, sp: "spaceA", exists: true}},
		{"rlOdd", objectLoad{pending: true, sp: "spaceA", exists: true, leaves: []LocalLeaf{
			{Dataset: testDS, RecordId: "r1", Value: leafValue(t, "1")},
			{Path: []string{"a", ""}, Value: leafValue(t, `"s"`)},
			{Dataset: testDS, RecordId: "r4", Path: []string{"y"}, Value: leafValue(t, "null")},
		}}},
	}
	for _, tc := range tests {
		t.Run(tc.id, func(t *testing.T) {
			assertObjectLoad(t, f, tc.id, tc.want)
		})
	}

	t.Run("StaleObjects", func(t *testing.T) {
		ids, err := StaleObjects(ctx, f.coll, "spaceA", map[string]int{testDS: metaTestBlocksVersion, "chat": 3})
		require.NoError(t, err)
		slices.Sort(ids)
		assert.Equal(t, []string{"rlEmpty", "rlNull", "rlObject", "rlOdd"}, ids)
	})
}

// LoadAndSeedMeta on a loaded controller: an absent row changes nothing, a row overwrites both watermarks, nothing clears a pending rebuild.
func TestMetaRow_LoadAndSeedMetaOnLoadedController(t *testing.T) {
	f := openMetaFixture(t, metaLoaderRows...)
	ctrl := newMetaController(t, f.db, "reindex", "spaceA")
	require.True(t, ctrl.ReindexPending())

	_, empty := openMetaColl(t)
	stored, err := ctrl.LoadAndSeedMeta(ctx, empty)
	require.NoError(t, err)
	assert.Nil(t, stored)
	assert.Equal(t, uint64(0), ctrl.MaxAddSeq())
	assert.Equal(t, uint64(11), seededApplySeq(ctrl))
	assert.True(t, ctrl.ReindexPending())
	assert.Len(t, ctrl.ReindexLocalLeaves(), 1)

	other := openMetaFixture(t, `{"id":"reindex","q":4}`)
	stored, err = ctrl.LoadAndSeedMeta(ctx, other.coll)
	require.NoError(t, err)
	assert.Nil(t, stored)
	assert.Equal(t, uint64(4), ctrl.MaxAddSeq())
	assert.Equal(t, uint64(0), seededApplySeq(ctrl))
	assert.True(t, ctrl.ReindexPending(), "a row without rl does not clear the flag")
	assert.Len(t, ctrl.ReindexLocalLeaves(), 1)
	assert.Equal(t, []string{"blocks"}, ctrl.StaleDatasets(), "computed once at construction")
}

// The change feed reads sp, as and del: scoped rows above since, ascending by as, capped by limit; and the space's highest as.
func TestMetaRow_ChangeFeedLoaders(t *testing.T) {
	f := openMetaFixture(t, append(append([]string{}, metaLoaderRows...),
		`{"id":"legacy1","sp":"spaceL","q":4}`,
		`{"id":"legacy2","sp":"spaceM","q":40}`,
		`{"id":"m1","sp":"spaceM","as":3}`,
	)...)
	changed := func(spaceId string, since uint64, limit int) []ObjectSeq {
		got, err := QueryChangedObjects(ctx, f.coll, ChangedObjectsQuery{SpaceId: spaceId, Since: since, Limit: limit})
		require.NoError(t, err)
		return got
	}
	all := []ObjectSeq{
		{ObjectId: "full", ApplySeq: 9},
		{ObjectId: "noHv", ApplySeq: 10},
		{ObjectId: "reindex", ApplySeq: 11},
		{ObjectId: "deleted", ApplySeq: 12, Deleted: true},
		{ObjectId: "delOnly", ApplySeq: 13, Deleted: true},
	}
	assert.Equal(t, all, changed("spaceA", 0, 0))
	assert.Equal(t, all[2:], changed("spaceA", 10, 0))
	assert.Equal(t, all[:2], changed("spaceA", 0, 2))
	assert.Empty(t, changed("spaceA", 13, 0))
	assert.Equal(t, []ObjectSeq{{ObjectId: "otherSp", ApplySeq: 20}}, changed("spaceB", 0, 0))
	assert.Empty(t, changed("spaceL", 0, 0))
	assert.Equal(t, []ObjectSeq{{ObjectId: "m1", ApplySeq: 3}}, changed("spaceM", 0, 0))
	assert.Empty(t, changed("spaceC", 0, 0))

	for spaceId, want := range map[string]uint64{"spaceA": 13, "spaceB": 20, "spaceL": 0, "spaceM": 3, "spaceC": 0} {
		got, err := MaxObjectApplySeq(ctx, f.coll, spaceId)
		require.NoError(t, err)
		assert.Equal(t, want, got, spaceId)
	}
}

// Space-row loaders for no row and for rows with and without each key.
func TestMetaRow_SpaceLoaders(t *testing.T) {
	tests := []struct {
		name    string
		row     string // "" = no row
		addSeq  uint64
		head    string
		ver     int
		gen     string // "" = LoadOrInitGeneration mints one
		flagged bool   // asbf set: BackfillApplySeq writes nothing
	}{
		{name: "no row"},
		{name: "empty row", row: `{"id":"space:s"}`},
		{name: "q only", row: `{"id":"space:s","q":100}`, addSeq: 100},
		{name: "dh only", row: `{"id":"space:s","dh":"h1"}`, head: "h1"},
		{name: "dv only", row: `{"id":"space:s","dv":3}`, ver: 3},
		{name: "empty gen", row: `{"id":"space:s","gen":""}`},
		{name: "number gen", row: `{"id":"space:s","gen":7}`},
		{name: "asbf false", row: `{"id":"space:s","asbf":false}`},
		{name: "full", row: `{"id":"space:s","q":100,"dh":"h1","dv":3,"gen":"g-1","asbf":true}`,
			addSeq: 100, head: "h1", ver: 3, gen: "g-1", flagged: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := openMetaFixture(t, `{"id":"legacy","sp":"s","q":4}`)
			if tc.row != "" {
				insertMetaRows(t, f.coll, tc.row)
			}
			addSeq, err := LoadSpaceMaxAddSeq(ctx, f.coll, "s")
			require.NoError(t, err)
			assert.Equal(t, tc.addSeq, addSeq, "LoadSpaceMaxAddSeq")
			head, ver, err := LoadSpaceDeletedGate(ctx, f.coll, "s")
			require.NoError(t, err)
			assert.Equal(t, tc.head, head, "LoadSpaceDeletedGate head")
			assert.Equal(t, tc.ver, ver, "LoadSpaceDeletedGate ver")

			gen, err := LoadOrInitGeneration(ctx, f.coll, "s")
			require.NoError(t, err)
			if tc.gen != "" {
				assert.Equal(t, tc.gen, gen)
			} else {
				assert.Regexp(t, `^[0-9a-f]{24}$`, gen)
				assert.Equal(t, fmt.Sprintf("%q", gen), storedMetaRow(t, f.coll, "space:s").Get("gen").String())
			}

			require.NoError(t, BackfillApplySeq(ctx, f.coll, "s"))
			if tc.flagged {
				assertMetaRow(t, f.coll, "legacy", `{"id":"legacy","sp":"s","q":4}`)
			} else {
				assertMetaRow(t, f.coll, "legacy", `{"id":"legacy","sp":"s","q":4,"as":4}`)
			}
		})
	}
}
