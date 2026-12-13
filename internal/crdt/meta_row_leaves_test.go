package crdt

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metaRLGoldenFile is the stored "rl" form of metaRLLeaves.
const metaRLGoldenFile = "meta_rl_leaves.json"

// metaRLLeaves are the readable leaves the golden file holds, in order.
func metaRLLeaves(t *testing.T) []LocalLeaf {
	t.Helper()
	return []LocalLeaf{
		{Dataset: testDS, RecordId: "r1", Path: []string{"pinned"}, Value: leafValue(t, "true")},
		{Dataset: "objects", RecordId: "obj1", Path: []string{"typeA", "pLocal"}, Value: leafValue(t, "7")},
		{Dataset: testDS, RecordId: "r2", Path: []string{"meta"}, Value: leafValue(t, `{"k":"v","n":[1,2.5],"o":{"x":null}}`)},
		{Dataset: testDS, RecordId: "r3", Value: leafValue(t, `"s"`)},
		{Dataset: testDS, RecordId: "r4", Path: []string{"blob"}, Value: leafValue(t, `{"$binary":"AAEC/w=="}`)},
		{Dataset: testDS, RecordId: "r5", Path: []string{"f"}, Value: leafValue(t, "false")},
		{Path: []string{""}, Value: leafValue(t, "0")},
	}
}

func readMetaRLGolden(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", metaRLGoldenFile))
	require.NoError(t, err)
	return string(b)
}

// ResetForReindex stores readable leaves in _reindex_local as the golden array, in input
// order, dropping leaves whose Value does not parse.
func TestMetaRow_LocalLeavesEncodeGolden(t *testing.T) {
	db, coll := openMetaColl(t)
	leaves := metaRLLeaves(t)
	input := append([]LocalLeaf{}, leaves[:1]...)
	input = append(input, LocalLeaf{Dataset: testDS, RecordId: "bad", Path: []string{"x"}, Value: []byte{0xff}})
	input = append(input, leaves[1:]...)
	input = append(input, LocalLeaf{Dataset: testDS, RecordId: "empty", Path: []string{"x"}})

	require.NoError(t, newMetaController(t, db, "obj1", "spaceA").ResetForReindex(ctx, input))
	assert.Nil(t, storedMetaRow(t, coll, "obj1").Get("rl"))
	assert.True(t, storedMetaRow(t, coll, "obj1").GetBool("rp"))
	localColl, err := db.OpenCollection(ctx, ReindexLocalCollectionName)
	require.NoError(t, err)
	chunkDoc, err := localColl.FindId(ctx, "obj1 00000000")
	require.NoError(t, err)
	rl := chunkDoc.Value().Get("l")
	require.NotNil(t, rl)
	assert.JSONEq(t, readMetaRLGolden(t), rl.String())
	assert.Equal(t, anyenc.TypeBinary, rl.Get("4", "v").Type(), "binary leaf keeps its kind")
}

// Leaves written by ResetForReindex come back from a fresh controller
// unchanged; an empty Path reads back as nil.
func TestMetaRow_LocalLeavesRoundTrip(t *testing.T) {
	db, _ := openMetaColl(t)
	leaves := metaRLLeaves(t)
	require.NoError(t, newMetaController(t, db, "obj1", "spaceA").ResetForReindex(ctx, leaves))

	next := newMetaController(t, db, "obj1", "spaceA")
	require.True(t, next.ReindexPending())
	assert.Equal(t, leaves, next.ReindexLocalLeaves())

	emptyPath := []LocalLeaf{{Dataset: testDS, RecordId: "r1", Path: []string{}, Value: leafValue(t, "1")}}
	require.NoError(t, next.ResetForReindex(ctx, emptyPath))
	got := newMetaController(t, db, "obj1", "spaceA").ReindexLocalLeaves()
	require.Len(t, got, 1)
	assert.Nil(t, got[0].Path)
}

// A row holding the golden "rl" array decodes to metaRLLeaves.
func TestMetaRow_LocalLeavesDecodeGolden(t *testing.T) {
	db, coll := openMetaColl(t)
	insertMetaRows(t, coll, `{"id":"obj1","q":0,"as":3,"sp":"spaceA","rl":`+readMetaRLGolden(t)+`}`)

	ctrl := newMetaController(t, db, "obj1", "spaceA")
	assert.True(t, ctrl.ReindexPending())
	assert.Equal(t, metaRLLeaves(t), ctrl.ReindexLocalLeaves())
}
