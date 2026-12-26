package spaceimpl

import (
	"context"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
	"github.com/anyproto/any-sync-sdk/space"
)

type rvDev struct {
	t     *testing.T
	ctx   context.Context
	app   *anysyncx.App
	sp    *spaceImpl
	store *spaceobjects.Store
}

func rvDevice(t *testing.T, device string) *rvDev {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	off := false
	app, err := anysyncx.New(ctx, config.Config{
		Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: []byte(wtOfflineNodeConf)},
		P2P:     config.P2P{Enabled: &off},
	}, wtKeys{account: wtKey("account"), device: wtKey("device/" + device)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = app.Close(context.Background()) })
	signKey := app.AccountKeys().SignKey
	payload := spacepayloads.SpaceDerivePayload{
		SigningKey: signKey, MasterKey: signKey, SpaceType: "wt.space",
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
	spaceId, err := app.SpaceService().DeriveId(ctx, payload)
	require.NoError(t, err)
	app.MarkSpaceLocalOnly(spaceId)
	_, err = app.SpaceService().DeriveSpace(ctx, payload)
	require.NoError(t, err)
	db, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := spaceobjects.NewStore(spaceobjects.StoreConfig{
		Space: loadedSpace(t, app, spaceId), DB: db, SignKey: signKey, SpaceId: spaceId,
		Alloc: object.NewVersionAllocator(""),
	})
	require.NoError(t, store.EnsureApplySeq(ctx))
	t.Cleanup(func() { _ = store.Close() })
	return &rvDev{t: t, ctx: ctx, app: app, store: store, sp: newSpace(spaceId, app, nil, store, nil)}
}

func (d *rvDev) payload(id string) treestorage.TreeStorageCreatePayload {
	d.t.Helper()
	ts, err := loadedSpace(d.t, d.app, d.sp.id).Storage().TreeStorage(d.ctx, id)
	require.NoError(d.t, err)
	root, err := ts.Root(d.ctx)
	require.NoError(d.t, err)
	heads, err := ts.Heads(d.ctx)
	require.NoError(d.t, err)
	p := treestorage.TreeStorageCreatePayload{
		RootRawChange: &treechangeproto.RawTreeChangeWithId{RawChange: root.RawChange, Id: root.Id}, Heads: heads}
	require.NoError(d.t, ts.GetAfterOrder(d.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		if sc.Id != root.Id {
			p.Changes = append(p.Changes, &treechangeproto.RawTreeChangeWithId{RawChange: append([]byte(nil), sc.RawChange...), Id: sc.Id})
		}
		return true, nil
	}))
	return p
}

// sync gives d every change of the object's tree that from holds.
func (d *rvDev) sync(from *rvDev, id string) {
	d.t.Helper()
	p := from.payload(id)
	obj, err := d.store.PutTreeFromPayload(d.ctx, p)
	require.NoError(d.t, err)
	tree := obj.Tree()
	tree.Lock()
	defer tree.Unlock()
	_, err = tree.AddRawChanges(d.ctx, objecttree.RawChangesPayload{NewHeads: p.Heads, RawChanges: p.Changes})
	require.NoError(d.t, err)
}

func (d *rvDev) heads(id string) []string {
	o, err := d.store.Get(d.ctx, id)
	require.NoError(d.t, err)
	return o.Tree().Heads()
}

func (d *rvDev) val(obj, typ, prop string) string {
	row, err := d.sp.Objects().Get(d.ctx, obj)
	require.NoError(d.t, err)
	return row.GetString(typ, prop)
}

// Public API only, real trees. A and C add a property to one type
// concurrently. B gets C's definition, then what A wrote with both, then A's.
func rvRun(t *testing.T, concurrent bool) {
	a, b, c := rvDevice(t, "a"), rvDevice(t, "b"), rvDevice(t, "c")
	hole, lostCreate, lostSet := 0, 0, 0
	for range 10 {
		typ, err := a.sp.Types().Create(a.ctx, space.TypeCreateParams{Name: "Task"})
		require.NoError(t, err)
		b.sync(a, typ)
		c.sync(a, typ)
		plain, err := a.sp.Objects().Create(a.ctx, space.CreateObjectOpts{Type: typ})
		require.NoError(t, err)

		p1, err := a.sp.Types().AddProperty(a.ctx, typ, space.PropertyDraft{Name: "One", Kind: space.PropertyKindString})
		require.NoError(t, err)
		if !concurrent {
			c.sync(a, typ)
		}
		p2, err := c.sp.Types().AddProperty(c.ctx, typ, space.PropertyDraft{Name: "Two", Kind: space.PropertyKindString})
		require.NoError(t, err)
		if concurrent {
			b.sync(c, typ) // B has Two, not One
		}
		a.sync(c, typ) // A has both

		vals := map[string]any{p1: "one", p2: "two"}
		created, err := a.sp.Objects().Create(a.ctx, space.CreateObjectOpts{Type: typ, InitialProperties: map[string]map[string]any{typ: vals}})
		require.NoError(t, err)
		_, err = a.sp.Properties().Set(a.ctx, plain, typ, map[string]any{p1: "one"}) // names only One's value
		require.NoError(t, err)

		b.sync(a, created)
		b.sync(a, plain)
		if b.val(created, typ, p2) == "two" {
			hole++ // applied before One is here
		}
		b.sync(a, typ)
		require.NoError(t, b.store.Drain(b.ctx))
		for _, id := range []string{typ, created, plain} {
			require.ElementsMatch(t, a.heads(id), b.heads(id))
		}
		require.Equal(t, "one", a.val(created, typ, p1))
		require.Equal(t, "one", a.val(plain, typ, p1))
		if b.val(created, typ, p1) != "one" {
			lostCreate++
		}
		if b.val(plain, typ, p1) != "one" {
			lostSet++
		}
		if hole == 1 && lostCreate == 1 {
			require.NoError(t, b.store.Reindex(b.ctx, created))
			t.Logf("after a rebuild on B: %q", b.val(created, typ, p1))
		}
	}
	t.Logf("concurrent=%v: applied before the definition %d of 10; lost by Objects().Create %d, by Properties().Set %d", concurrent, hole, lostCreate, lostSet)
	assert.Zero(t, lostCreate+lostSet, "same DAG on both devices, different rows")
}

func TestReview04_ConcurrentProperties(t *testing.T)        { rvRun(t, true) }
func TestReview04_SequentialPropertiesControl(t *testing.T) { rvRun(t, false) }
