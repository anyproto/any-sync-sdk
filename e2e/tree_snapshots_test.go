package e2e

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anysyncsdk "github.com/anyproto/any-sync-sdk"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/space"
)

// snapshotDevice is one device of the test account.
type snapshotDevice struct {
	t        *testing.T
	ctx      context.Context
	name     string
	cfg      config.Config
	provider *fixedSeedProvider
	sdk      *anysyncsdk.SDK
	sp       space.Space
	objId    string
}

// start opens the device on a data dir of its own.
func (d *snapshotDevice) start(yaml []byte) *snapshotDevice {
	d.t.Helper()
	d.cfg = config.Config{
		Storage: config.Storage{DataDir: d.t.TempDir(), Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
		Types:   []handler.Type{newNotesType()},
	}
	d.open()
	d.t.Cleanup(d.close)
	return d
}

func (d *snapshotDevice) open() {
	d.t.Helper()
	var err error
	d.sdk, err = anysyncsdk.Open(d.ctx, d.cfg, d.provider)
	require.NoError(d.t, err, d.name)
}

func (d *snapshotDevice) close() {
	if d.sdk != nil {
		_ = d.sdk.Close()
		d.sdk = nil
	}
}

// join waits for the space another device created.
func (d *snapshotDevice) join(spaceId, objId string) {
	d.t.Helper()
	d.objId = objId
	require.True(d.t, waitFor(d.ctx, time.Minute, 200*time.Millisecond, func() bool {
		var err error
		if d.sp, err = d.sdk.Spaces().Get(d.ctx, spaceId); err != nil {
			_ = d.sdk.Spaces().SyncSpaceList(d.ctx)
		}
		return err == nil
	}), "%s: space never arrived", d.name)
}

// write makes n changes over a few records shared by the devices.
func (d *snapshotDevice) write(phase string, n int) {
	for i := range n {
		_, err := d.sp.Modify(d.ctx, space.ModifyBatch{ObjectId: d.objId, Dataset: notesDataset, Records: []space.RecordModify{{
			Id: fmt.Sprint("rec-", i%7), Upsert: true,
			Ops: []space.Op{{Type: space.OpSet, Path: "text", Value: fmt.Sprint(phase, " ", d.name, " ", i)}},
		}, {
			Id: fmt.Sprint(phase, "-", d.name, "-", i), Upsert: true,
			Ops: []space.Op{{Type: space.OpSet, Path: "text", Value: "own"}},
		}}})
		assert.NoError(d.t, err, "%s: %s write %d", d.name, phase, i)
	}
}

func (d *snapshotDevice) texts() map[string]string {
	rows, err := d.sp.Query(d.objId, notesDataset).All(d.ctx)
	if err != nil {
		return nil
	}
	out := make(map[string]string, len(rows))
	for _, r := range rows {
		out[r.GetString("id")] = r.GetString("text")
	}
	return out
}

// requireSameTexts waits until every device holds the same total records.
func requireSameTexts(t *testing.T, total int, devices ...*snapshotDevice) {
	t.Helper()
	ctx := devices[0].ctx
	var got []map[string]string
	require.True(t, waitFor(ctx, time.Minute, 200*time.Millisecond, func() bool {
		got = got[:0]
		for _, d := range devices {
			_ = d.sp.SyncHeads(ctx)
			got = append(got, d.texts())
		}
		for _, g := range got {
			if len(g) != total || !maps.Equal(g, got[0]) {
				return false
			}
		}
		return true
	}), "devices never held the same %d records: %v", total, got)
}

// TestE2E_TreeSnapshotsAcrossDevices checks that devices whose writes become
// tree snapshots converge: while both write, when one comes back behind
// several snapshots, and when one starts from nothing; and that each device
// can view every version.
func TestE2E_TreeSnapshotsAcrossDevices(t *testing.T) {
	// Not parallel: the interval is a package variable.
	yaml, confPath, err := loadAnySyncNetwork()
	if err != nil {
		t.Skipf("no any-sync network config available at %s: %v", confPath, err)
	}
	prev := object.SnapshotInterval.Swap(8)
	defer object.SnapshotInterval.Store(prev)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	const shared = 7
	provider := newFixedSeedProvider(t)
	a := (&snapshotDevice{t: t, ctx: ctx, name: "a", provider: provider}).start(yaml)
	a.sp, err = a.sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Snapshots"})
	if err != nil {
		if isNoNetworkErr(err) {
			t.Skipf("network unreachable on space create: %v", err)
		}
		require.NoError(t, err)
	}
	a.objId, err = a.sp.Objects().Create(ctx, space.CreateObjectOpts{Type: "notes-type"})
	require.NoError(t, err)
	a.write("first", 20)
	b := (&snapshotDevice{t: t, ctx: ctx, name: "b", provider: sameAccountFreshDevice(t, provider)}).start(yaml)
	b.join(a.sp.Id(), a.objId)
	requireSameTexts(t, shared+20, a, b)

	var wg sync.WaitGroup
	for _, d := range []*snapshotDevice{a, b} {
		wg.Go(func() { d.write("both", 30) })
	}
	wg.Wait()
	requireSameTexts(t, shared+80, a, b)

	b.close()
	a.write("away", 30)
	b.open()
	b.join(a.sp.Id(), a.objId)
	b.write("back", 10)
	requireSameTexts(t, shared+120, a, b)

	c := (&snapshotDevice{t: t, ctx: ctx, name: "c", provider: sameAccountFreshDevice(t, provider)}).start(yaml)
	c.join(a.sp.Id(), a.objId)
	requireSameTexts(t, shared+120, a, b, c)

	for _, d := range []*snapshotDevice{a, b, c} {
		dbg, err := d.sp.Debug().Object(ctx, d.objId)
		require.NoError(t, err)
		assert.Greater(t, dbg.Snapshots, 5, d.name)
		t.Logf("%s: %d changes, %d snapshots, %d branches", d.name, dbg.TreeLen, dbg.Snapshots, dbg.BranchCount)

		list, err := d.sp.History().ListChanges(ctx, d.objId, space.HistoryFilter{Dataset: notesDataset}, 200, "")
		require.NoError(t, err)
		require.Len(t, list.Changes, 120, d.name)
		for i, ch := range list.Changes {
			if i%4 != 0 {
				continue
			}
			view, err := d.sp.History().ViewAt(ctx, d.objId, ch.Version)
			require.NoError(t, err, "%s: version %d", d.name, i)
			recs, err := view.Records(ctx, notesDataset)
			require.NoError(t, err, "%s: version %d", d.name, i)
			assert.NotEmpty(t, recs)
			require.NoError(t, view.Close())
		}
		_, err = d.sp.History().Diff(ctx, d.objId, list.Changes[len(list.Changes)-1].Version, list.Changes[0].Version, space.DiffFilter{Dataset: notesDataset})
		require.NoError(t, err, d.name)
	}
}
