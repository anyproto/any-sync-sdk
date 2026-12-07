package crdt

import (
	"context"
	"errors"
	"slices"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metaTestBlocksVersion is the "blocks" handler version the _meta row tests register.
const metaTestBlocksVersion = 2

// seededApplySeq reads the controller's in-memory applySeq watermark; the only unexported access in the _meta row tests.
func seededApplySeq(c *Controller) uint64 { return c.maxApplySeq.Load() }

// objectMeta is the watermark part of a MetaWrite.
type objectMeta struct {
	addSeq   uint64
	applySeq uint64
	versions map[string]int
	spaceId  string
}

// persistObjectMeta is the only plain WriteMetaRow call in the _meta row tests.
func persistObjectMeta(t *testing.T, coll anystore.Collection, id string, m objectMeta) {
	t.Helper()
	require.NoError(t, WriteMetaRow(ctx, coll, MetaWrite{
		ObjectId: id, SpaceId: m.spaceId, MaxAddSeq: m.addSeq, MaxApplySeq: m.applySeq, HandlerVersions: m.versions,
	}))
}

// metaFixture is a store and its _meta collection.
type metaFixture struct {
	db   anystore.DB
	coll anystore.Collection
}

// openMetaFixture opens a store with the _meta indexes and the given hand-built rows.
func openMetaFixture(t *testing.T, rows ...string) metaFixture {
	t.Helper()
	db, coll := openMetaColl(t)
	require.NoError(t, EnsureMetaIndexes(ctx, coll))
	insertMetaRows(t, coll, rows...)
	return metaFixture{db: db, coll: coll}
}

// newMetaController builds a controller for objectId with "blocks" at metaTestBlocksVersion, scoped to spaceId.
func newMetaController(t *testing.T, db anystore.DB, objectId, spaceId string) *Controller {
	t.Helper()
	ctrl, err := NewController(ctx, objectId, db, HandlerReg{
		Name: testDS, Version: metaTestBlocksVersion, Handler: DefaultHandler{}, Schema: dynSchema,
	})
	require.NoError(t, err)
	ctrl.SetSpaceId(spaceId)
	return ctrl
}

// seedFromMeta seeds an applySeq allocator the way the store does: from the space's highest object row.
func seedFromMeta(coll anystore.Collection, spaceId string) *ApplySeqAllocator {
	return NewApplySeqAllocator(func(ctx context.Context) (uint64, error) {
		return MaxObjectApplySeq(ctx, coll, spaceId)
	})
}

// storedMetaRow returns a detached copy of the stored document, nil when absent.
func storedMetaRow(t *testing.T, coll anystore.Collection, id string) *anyenc.Value {
	t.Helper()
	doc, err := coll.FindId(ctx, id)
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil
	}
	require.NoError(t, err)
	v, err := anyenc.Parse(doc.Value().MarshalTo(nil))
	require.NoError(t, err)
	return v
}

// assertMetaRow compares the stored document with want, written as JSON
// (binary as {"$binary":"<base64>"}); object key order is ignored.
func assertMetaRow(t *testing.T, coll anystore.Collection, id, want string) {
	t.Helper()
	v := storedMetaRow(t, coll, id)
	if !assert.NotNil(t, v, "row %q is missing", id) {
		return
	}
	assert.JSONEq(t, want, v.String(), "row %q", id)
}

// insertMetaRows writes hand-built JSON documents straight into the collection.
func insertMetaRows(t *testing.T, coll anystore.Collection, docs ...string) {
	t.Helper()
	for _, doc := range docs {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(doc)), doc)
	}
}

// objectKeys lists an object's keys in stored order.
func objectKeys(t *testing.T, v *anyenc.Value) []string {
	t.Helper()
	obj, err := v.Object()
	require.NoError(t, err)
	var keys []string
	obj.Visit(func(k []byte, _ *anyenc.Value) { keys = append(keys, string(k)) })
	return keys
}

// metaRowKeys lists the stored document's top-level keys in stored order.
func metaRowKeys(t *testing.T, coll anystore.Collection, id string) []string {
	t.Helper()
	v := storedMetaRow(t, coll, id)
	require.NotNil(t, v, "row %q is missing", id)
	return objectKeys(t, v)
}

// metaRowKinds maps each top-level key of the stored document to its anyenc kind.
func metaRowKinds(t *testing.T, coll anystore.Collection, id string) map[string]string {
	t.Helper()
	v := storedMetaRow(t, coll, id)
	require.NotNil(t, v, "row %q is missing", id)
	obj, err := v.Object()
	require.NoError(t, err)
	kinds := map[string]string{}
	obj.Visit(func(k []byte, vv *anyenc.Value) {
		kind := vv.Type().String()
		if vv.Type() == anyenc.TypeTrue || vv.Type() == anyenc.TypeFalse {
			kind = "bool"
		}
		kinds[string(k)] = kind
	})
	return kinds
}

// metaRowIds lists every stored document id, sorted.
func metaRowIds(t *testing.T, coll anystore.Collection) []string {
	t.Helper()
	iter, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []string
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err)
		ids = append(ids, doc.Value().GetString(IdField))
	}
	require.NoError(t, iter.Err())
	slices.Sort(ids)
	return ids
}

// assertVersions compares handler-version maps, treating nil and empty as equal.
func assertVersions(t *testing.T, want, got map[string]int, msgAndArgs ...any) {
	t.Helper()
	if len(want) == 0 && len(got) == 0 {
		return
	}
	assert.Equal(t, want, got, msgAndArgs...)
}

// leafValue is the anyenc encoding a LocalLeaf carries.
func leafValue(t *testing.T, json string) []byte {
	t.Helper()
	v, err := anyenc.ParseJson(json)
	require.NoError(t, err)
	return v.MarshalTo(nil)
}
