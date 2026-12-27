package spaceobjects

import (
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

const (
	awDataset      = "aw_notes"
	awOwnedDataset = "aw_owned"
)

// awOwnerDeletes lets only the object's author delete.
type awOwnerDeletes struct{ crdt.DefaultHandler }

func (awOwnerDeletes) BeforeDelete(ctx *crdt.ChangeCtx, _ *crdt.RecordChange, _ *crdt.Sink) error {
	if ch := ctx.Change; ch.Creator == "" || ch.Creator != ch.ObjectAuthor || ch.ObjectId == "" || ch.SpaceId == "" || ch.Timestamp == 0 || ch.ObjectCreatedAt == 0 {
		return crdt.ErrValidation
	}
	return nil
}

// awDevices is one object held by two devices of one account.
type awDevices struct {
	envA, envB *loadEnv
	a, b       *object.Object
}

func newAWDevices(t *testing.T) awDevices {
	exts := []handler.Type{{Id: "aw-type", Name: "AW", Datasets: []handler.Dataset{{
		Name: awOwnedDataset, HandlerVersion: 1, Handler: awOwnerDeletes{},
		Schema: schema.Dataset{IdRule: schema.IdUser, Fields: []schema.Field{{Id: "text", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone}}},
	}, {
		Name: awDataset, HandlerVersion: 1,
		Schema: schema.Dataset{IdRule: schema.IdUser, DeleteBy: schema.DeleteByAuthor, Fields: []schema.Field{
			{Id: "text", Schema: schema.Leaf(schema.KindString), MutableBy: schema.MutableByAnyone},
			{Id: "pinned", Schema: schema.Leaf(schema.KindString)},
			{Id: "by", Stamp: schema.StampCreator},
		}},
	}}}}
	envA, envB := newLoadEnv(t, "a"), newLoadEnv(t, "b")
	sa, sb := envA.openTypes(t, "a", exts), envB.openTypes(t, "b", exts)
	objA, err := sa.st.Create(envA.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	objB, err := sb.st.PutTreeFromPayload(envB.ctx, envA.treePayload(t, objA.Id()))
	require.NoError(t, err)
	return awDevices{envA, envB, objA, objB}
}

func (d awDevices) exchange(t *testing.T) {
	pa, pb := d.envA.treePayload(t, d.a.Id()), d.envB.treePayload(t, d.b.Id())
	d.envB.deliver(t, d.b, pa)
	d.envA.deliver(t, d.a, pb)
	require.ElementsMatch(t, d.a.Tree().Heads(), d.b.Tree().Heads(), "same DAG")
}

func awSet(field, value string) crdt.Op {
	a := &anyenc.Arena{}
	return crdt.Op{Type: crdt.OpSet, Path: []string{field}, Payload: a.NewString(value)}
}

func awChange(recs ...crdt.RecordChange) crdt.Change {
	return crdt.Change{Dataset: awDataset, Records: recs}
}

// Device A writes a record that only device B has: B would accept the write.
func TestLocalWrite_AbsentRecordIsNotStored(t *testing.T) {
	for name, op := range map[string]crdt.Op{"strict modify": awSet("text", "bye"), "author-gated delete": {Type: crdt.OpDelete}} {
		t.Run(name, func(t *testing.T) {
			d := newAWDevices(t)
			_, err := d.b.LocalWrite(d.envB.ctx, awChange(crdt.RecordChange{Id: "intro", Upsert: true, Ops: []crdt.Op{awSet("text", "hello")}}))
			require.NoError(t, err)

			heads := d.a.Tree().Heads()
			res, err := d.a.LocalWrite(d.envA.ctx, awChange(crdt.RecordChange{Id: "intro", Ops: []crdt.Op{op}}))
			require.NoError(t, err)
			require.Len(t, res.Rejections, 1)
			assert.Equal(t, -1, res.Rejections[0].OpIndex)
			assert.Equal(t, "intro", res.Rejections[0].RecordId)
			assert.Equal(t, []string{"intro"}, res.RecordIds)
			assert.Empty(t, res.ChangeId)
			assert.Equal(t, heads, d.a.Tree().Heads(), "nothing stored")

			d.exchange(t)
			for _, rec := range []*anyenc.Value{d.a.Controller().Get(d.envA.ctx, awDataset, "intro"), d.b.Controller().Get(d.envB.ctx, awDataset, "intro")} {
				require.NotNil(t, rec)
				assert.Nil(t, rec.Get(crdt.DeletedAtField))
				assert.Equal(t, "hello", rec.GetString("text"))
			}

			// A has the record now, and the same write goes through on both.
			res, err = d.a.LocalWrite(d.envA.ctx, awChange(crdt.RecordChange{Id: "intro", Ops: []crdt.Op{op}}))
			require.NoError(t, err)
			require.Empty(t, res.Rejections)
			d.exchange(t)
			assert.Equal(t, d.a.Controller().Get(d.envA.ctx, awDataset, "intro").Get("text"), d.b.Controller().Get(d.envB.ctx, awDataset, "intro").Get("text"))
		})
	}
}

// A handler that accepts the delete at apply accepts it before the store too.
func TestLocalWrite_AbsentDeleteItsHandlerAccepts(t *testing.T) {
	d := newAWDevices(t)
	res, err := d.a.LocalWrite(d.envA.ctx, crdt.Change{Dataset: awOwnedDataset, Records: []crdt.RecordChange{{Id: "x", Ops: []crdt.Op{{Type: crdt.OpDelete}}}}})
	require.NoError(t, err)
	assert.Empty(t, res.Rejections)
	assert.NotEmpty(t, res.ChangeId)
}

// The rest of a batch is written, and the result keeps the batch's indices.
func TestLocalWrite_AbsentRecordInABatch(t *testing.T) {
	d := newAWDevices(t)
	_, err := d.a.LocalWrite(d.envA.ctx, awChange(crdt.RecordChange{Id: "old", Upsert: true, Ops: []crdt.Op{awSet("pinned", "p")}}))
	require.NoError(t, err)
	// The other device has the two records that this one lacks.
	_, err = d.b.LocalWrite(d.envB.ctx, awChange(
		crdt.RecordChange{Id: "gone", Upsert: true, Ops: []crdt.Op{awSet("text", "theirs")}},
		crdt.RecordChange{Id: "never", Upsert: true, Ops: []crdt.Op{awSet("text", "theirs")}},
	))
	require.NoError(t, err)

	res, err := d.a.LocalWrite(d.envA.ctx, awChange(
		crdt.RecordChange{Id: "gone", Ops: []crdt.Op{awSet("text", "x")}},
		crdt.RecordChange{Id: "new", Upsert: true, Ops: []crdt.Op{awSet("pinned", "a")}},
		crdt.RecordChange{Id: "new", Ops: []crdt.Op{awSet("text", "b")}}, // created by the record before it
		crdt.RecordChange{Id: "never", Ops: []crdt.Op{{Type: crdt.OpDelete}}},
		crdt.RecordChange{Id: "old", Ops: []crdt.Op{{Type: crdt.OpDelete}}},
		crdt.RecordChange{Id: "old", Ops: []crdt.Op{awSet("text", "late")}}, // stored, and rejected at apply
		crdt.RecordChange{Id: "gone", Ops: []crdt.Op{awSet("text", "y")}},
	))
	require.NoError(t, err)
	assert.NotEmpty(t, res.ChangeId)
	assert.Equal(t, []string{"gone", "new", "new", "never", "old", "old", "gone"}, res.RecordIds)
	var refused []int
	for _, rej := range res.Rejections {
		assert.Equal(t, res.RecordIds[rej.RecordIndex], rej.RecordId)
		refused = append(refused, rej.RecordIndex)
	}
	assert.ElementsMatch(t, []int{0, 3, 5, 6}, refused)

	d.exchange(t)
	for _, get := range []func(string) *anyenc.Value{
		func(id string) *anyenc.Value { return d.a.Controller().Get(d.envA.ctx, awDataset, id) },
		func(id string) *anyenc.Value { return d.b.Controller().Get(d.envB.ctx, awDataset, id) },
	} {
		assert.Equal(t, "b", get("new").GetString("text"))
		assert.NotNil(t, get("old").Get(crdt.DeletedAtField))
		assert.Equal(t, "theirs", get("gone").GetString("text"))
		assert.Equal(t, "theirs", get("never").GetString("text"))
	}
}
