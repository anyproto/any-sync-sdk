package anysyncsdk

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/space"
)

const (
	tsType     = "ts-chat"
	tsMessages = "ts_messages"
)

// tsSnapshotEvery makes every write past n loaded changes a tree snapshot.
func tsSnapshotEvery(t *testing.T, n int64) {
	t.Helper()
	prev := object.SnapshotInterval.Swap(n)
	prevJitter := object.SnapshotJitter.Swap(0)
	t.Cleanup(func() {
		object.SnapshotInterval.Store(prev)
		object.SnapshotJitter.Store(prevJitter)
	})
}

// tsConfig declares messages only their author may edit or delete.
func tsConfig(t *testing.T, dataDir string) config.Config {
	t.Helper()
	cfg := wmConfig(t, dataDir)
	cfg.Types = append(cfg.Types, handler.Type{Id: tsType, Name: "Chat", Datasets: []handler.Dataset{{
		Name:        tsMessages,
		DataVersion: "ts-v1",
		Schema: handler.Schema{DeleteBy: handler.DeleteByAuthor, Fields: []handler.Field{
			{Id: "text", Schema: handler.Leaf(handler.PropertyKindString), Required: true, MutableBy: handler.MutableByAuthor},
			{Id: "by", Stamp: handler.StampCreator},
		}},
	}}})
	return cfg
}

// tsDevice is one data dir with a chat object in it.
type tsDevice struct {
	t       *testing.T
	ctx     context.Context
	dataDir string
	sdk     *SDK
	sp      space.Space
	spaceId string
	chat    string
}

func newTSDevice(t *testing.T) *tsDevice {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	d := &tsDevice{t: t, ctx: ctx, dataDir: t.TempDir()}
	d.open()
	sp, err := d.sdk.Spaces().Create(ctx, space.CreateRequest{Name: "snapshots"})
	require.NoError(t, err)
	d.sp, d.spaceId = sp, sp.Id()
	d.chat, err = sp.Objects().Create(ctx, space.CreateObjectOpts{Type: tsType})
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.sdk.Close() })
	return d
}

func (d *tsDevice) open() {
	d.t.Helper()
	sdk, err := Open(d.ctx, tsConfig(d.t, d.dataDir), wmProvider(d.t, d.dataDir))
	require.NoError(d.t, err)
	d.sdk = sdk
	if d.spaceId != "" {
		d.sp, err = sdk.Spaces().Get(d.ctx, d.spaceId)
		require.NoError(d.t, err)
	}
}

// reopen restarts the SDK; between runs on the closed data dir.
func (d *tsDevice) reopen(between func()) {
	d.t.Helper()
	require.NoError(d.t, d.sdk.Close())
	if between != nil {
		between()
	}
	d.open()
}

// dropRows removes the materialized rows: the next open replays the trees,
// as a new device does.
func (d *tsDevice) dropRows() {
	d.t.Helper()
	files, err := filepath.Glob(filepath.Join(d.dataDir, "sdk.db*"))
	require.NoError(d.t, err)
	require.NotEmpty(d.t, files)
	for _, f := range files {
		require.NoError(d.t, os.Remove(f))
	}
}

func (d *tsDevice) modify(rec space.RecordModify) string {
	d.t.Helper()
	res, err := d.sp.Modify(d.ctx, space.ModifyBatch{ObjectId: d.chat, Dataset: tsMessages, Records: []space.RecordModify{rec}})
	require.NoError(d.t, err)
	require.Empty(d.t, res.Rejections)
	return res.RecordIds[0]
}

func (d *tsDevice) post(text string) string {
	d.t.Helper()
	return d.modify(space.RecordModify{Upsert: true, Ops: tsText(text)})
}

func (d *tsDevice) edit(id, text string) {
	d.t.Helper()
	d.modify(space.RecordModify{Id: id, Ops: tsText(text)})
}

func (d *tsDevice) remove(id string) {
	d.t.Helper()
	d.modify(space.RecordModify{Id: id, Ops: []space.Op{{Type: space.OpDelete}}})
}

func tsText(text string) []space.Op {
	return []space.Op{{Type: space.OpSet, Value: map[string]any{"text": text}}}
}

// messages returns id → "text by author".
func (d *tsDevice) messages() map[string]string {
	d.t.Helper()
	docs, err := d.sp.Query(d.chat, tsMessages).All(d.ctx)
	require.NoError(d.t, err)
	out := make(map[string]string, len(docs))
	for _, doc := range docs {
		out[doc.GetString("id")] = doc.GetString("text") + " by " + doc.GetString("by")
	}
	return out
}

func (d *tsDevice) createdAt() string {
	d.t.Helper()
	row, err := d.sp.QueryObjects().Filter(map[string]any{"id": d.chat}).One(d.ctx)
	require.NoError(d.t, err)
	require.NotNil(d.t, row.Get("createdAt"))
	return row.Get("createdAt").String()
}

// conversation posts ten messages, edits three and deletes three.
func (d *tsDevice) conversation() {
	d.t.Helper()
	ids := make([]string, 10)
	for i := range ids {
		ids[i] = d.post(fmt.Sprint("message ", i))
	}
	for _, id := range ids[:3] {
		d.edit(id, "edited")
	}
	for _, id := range ids[3:6] {
		d.remove(id)
	}
}

// eraseAuthors blanks the authors of the object's stored messages, as an
// SDK that can't replay tree snapshots leaves them.
func (d *tsDevice) eraseAuthors(objectId string) {
	d.t.Helper()
	d.updateRows(objectId+"_"+tsMessages, nil, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set("by", a.NewString(""))
		return v, true, nil
	}))
}

// updateRows changes rows of the closed device's database.
func (d *tsDevice) updateRows(collection string, filter query.Filter, mod query.Modifier) {
	d.t.Helper()
	db, err := anystore.Open(d.ctx, filepath.Join(d.dataDir, "sdk.db"), nil)
	require.NoError(d.t, err)
	defer func() { require.NoError(d.t, db.Close()) }()
	coll, err := db.OpenCollection(d.ctx, collection)
	require.NoError(d.t, err)
	res, err := coll.Find(filter).Update(d.ctx, mod)
	require.NoError(d.t, err)
	require.NotZero(d.t, res.Modified)
}

// A replay over tree snapshots rebuilds the rows it built live: authors,
// author-gated edits and deletes, and the object's creation time.
func TestTreeSnapshots_ReplayRebuildsTheSameRows(t *testing.T) {
	tsSnapshotEvery(t, 4)
	d := newTSDevice(t)
	// The object's creation and its snapshots fall into different seconds.
	time.Sleep(1100 * time.Millisecond)
	d.conversation()
	live, createdAt := d.messages(), d.createdAt()
	require.Len(t, live, 7)

	d.reopen(d.dropRows)
	assert.Equal(t, live, d.messages())
	assert.Equal(t, createdAt, d.createdAt())
}

// Every version stays readable after snapshots, and the debug counts cover
// the whole tree.
func TestTreeSnapshots_HistoryReachesTheRoot(t *testing.T) {
	tsSnapshotEvery(t, 4)
	d := newTSDevice(t)
	const posts = 12
	first := d.post("message 0")
	for i := 1; i < posts; i++ {
		d.post(fmt.Sprint("message ", i))
	}
	d.reopen(nil)

	list, err := d.sp.History().ListChanges(d.ctx, d.chat, space.HistoryFilter{Dataset: tsMessages}, 100, "")
	require.NoError(t, err)
	require.Len(t, list.Changes, posts)
	author := list.Changes[0].Author
	require.NotEmpty(t, author)
	for i, ch := range list.Changes { // newest first
		assert.Equal(t, author, ch.Author)
		view, err := d.sp.History().ViewAt(d.ctx, d.chat, ch.Version)
		require.NoError(t, err)
		recs, err := view.Records(d.ctx, tsMessages)
		require.NoError(t, err)
		assert.Len(t, recs, posts-i, "messages at version %d", i)
		require.NoError(t, view.Close())
	}

	oldest, newest := list.Changes[posts-1].Version, list.Changes[0].Version
	rec, err := d.sp.History().RecordAt(d.ctx, d.chat, tsMessages, first, oldest)
	require.NoError(t, err)
	require.NotNil(t, rec)
	assert.Equal(t, author, rec.GetString("by"))
	diff, err := d.sp.History().Diff(d.ctx, d.chat, oldest, newest, space.DiffFilter{Dataset: tsMessages})
	require.NoError(t, err)
	require.Len(t, diff.Datasets, 1)
	assert.Len(t, diff.Datasets[0].Records, posts-1)
	_, err = d.sp.History().ViewAt(d.ctx, d.chat, "no-such-version")
	assert.ErrorIs(t, err, space.ErrVersionNotFound)

	dbg, err := d.sp.Debug().Object(d.ctx, d.chat)
	require.NoError(t, err)
	assert.Greater(t, dbg.TreeLen, posts)
	assert.Greater(t, dbg.Snapshots, 2)
}

// Rows an older SDK built from a tree with snapshots are rebuilt once per
// space; an object without snapshots keeps its rows.
func TestTreeSnapshots_RowsOfAnOlderSDKAreRebuiltOnce(t *testing.T) {
	tsSnapshotEvery(t, 4)
	d := newTSDevice(t)
	short, err := d.sp.Objects().Create(d.ctx, space.CreateObjectOpts{Type: tsType})
	require.NoError(t, err)
	long := d.chat
	d.chat = short
	shortId := d.post("short")
	d.chat = long
	d.conversation()
	live := d.messages()
	require.Len(t, live, 7)

	asOlderSDK := query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Del("sr")
		return v, true, nil
	})
	d.reopen(func() {
		d.eraseAuthors(long)
		d.eraseAuthors(short)
		d.updateRows("_meta", query.Key{Path: []string{"id"}, Filter: query.NewComp(query.CompOpEq, "space:"+d.spaceId)}, asOlderSDK)
	})
	assert.Equal(t, live, d.messages())
	d.chat = short
	assert.Equal(t, "short by ", d.messages()[shortId], "no snapshot, no rebuild")
	d.chat = long

	d.reopen(func() { d.eraseAuthors(long) })
	for id, text := range d.messages() {
		assert.Regexp(t, " by $", text, "the pass runs once: %s", id)
	}
}
