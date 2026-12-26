package spaceobjects

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
)

type rvHookDB struct {
	anystore.DB
	before func(name string)
}

func (h *rvHookDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	if h.before != nil {
		h.before(name)
	}
	return h.DB.OpenCollection(ctx, name)
}

// The type is stale as after a handler version bump, and its lazy rebuild runs.
// At the wipe of <type>_<at>, an inbound change (or a rebuild) of an object of that type runs.
func rvRun(t *testing.T, at string, rebuildObject bool) {
	obj := ucObjs[0]
	a := &anyenc.Arena{}
	mk := func(tree, id string, ts int64, ch crdt.Change) ucStep {
		ch.ChangeId, ch.Timestamp = tree+"/"+id, ts
		return ucStep{tree: tree, label: id, ch: ch}
	}
	typ := mk(ucTypeId, "type", 1_700_000_001, ucTypeRow(ucTypeId))
	def := mk(ucTypeId, "def", 1_700_000_002, ucPropDef(ucPropS, "ps", ""))
	create := mk(obj, "create", 1_700_000_003, ucRow(obj, ucPair(ucTypeId, def.ch.ChangeId), true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
		anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId), ucTypeId+"."+ucPropS, a.NewString("t"))}))
	d := newUCDev(t, "d", nil)
	d.deliver(typ)
	d.deliver(def)
	if rebuildObject {
		d.deliver(create)
	}
	d.restart()
	stale := []string{ucTypeId}
	if rebuildObject {
		stale = append(stale, obj)
	}
	require.NoError(t, crdt.MarkSnapshotRowsStale(d.ctx, d.db, ucSpaceId, stale))
	fired := false
	var order []string
	d.st.db = &rvHookDB{DB: d.st.db, before: func(name string) {
		if d.st.gaps == nil || !d.st.gaps.Has(ucTypeId) {
			return
		}
		if len(name) > len(ucTypeId) && name[:len(ucTypeId)+1] == ucTypeId+"_" {
			order = append(order, name)
		}
		if name == ucTypeId+"_"+at && !fired {
			fired = true
			if rebuildObject {
				d.get(obj)
			} else {
				d.deliver(create)
			}
		}
	}}
	d.get(ucTypeId)
	require.True(t, fired)
	d.drain()
	d.drain()
	got := d.rawRow(obj).GetString(ucTypeId, ucPropS)
	t.Logf("opened for the wipe: %v", order)
	t.Logf("value=%q parked=%d rejected=[%s] gap=%v", got, len(countDetached(t, d.ctx, d.st)), d.rejKeys(obj), d.st.gaps.Has(obj))
	d.restart()
	d.get(obj)
	t.Logf("after a restart: value=%q", d.rawRow(obj).GetString(ucTypeId, ucPropS))
	require.Equal(t, "t", got)
}

func TestReview05_InboundDuringTypeWipe(t *testing.T)    { rvRun(t, "shortIds", false) }
func TestReview05_RebuildDuringTypeWipe(t *testing.T)    { rvRun(t, "shortIds", true) }
func TestReview05_InboundBeforeWipeControl(t *testing.T) { rvRun(t, "properties", false) }

// An upgrade that makes every row stale: a sweep loads the types and then the objects,
// one at a time, while a user opens the objects in another order. No hooks.
func TestReview05_UpgradeSweepMeetsUserOpens(t *testing.T) {
	const nTypes, perType, rounds = 20, 10, 4
	a := &anyenc.Arena{}
	d := newUCDev(t, "d", nil)
	var types, objs []string
	objType := map[string]string{}
	for i := 0; i < nTypes; i++ {
		tid := fmt.Sprintf("rvT%02d", i)
		tr, df := ucTypeRow(tid), ucPropDef(ucPropS, "ps", "")
		tr.ChangeId, tr.Timestamp = tid+"/type", 1_700_000_001
		df.ChangeId, df.Timestamp = tid+"/def", 1_700_000_002
		d.deliver(ucStep{tree: tid, ch: tr})
		d.deliver(ucStep{tree: tid, ch: df})
		types = append(types, tid)
		for k := 0; k < perType; k++ {
			o := fmt.Sprintf("rvO%02d_%02d", i, k)
			c := ucRow(o, ucPair(tid, df.ChangeId), true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
				anytype.TypeId+"."+anytype.FieldType, a.NewString(tid), tid+"."+ucPropS, a.NewString("t"))})
			c.ChangeId, c.Timestamp = o+"/create", 1_700_000_003
			d.deliver(ucStep{tree: o, ch: c})
			require.Equal(t, "t", d.rawRow(o).GetString(tid, ucPropS))
			objs = append(objs, o)
			objType[o] = tid
		}
	}
	total := 0
	for r := 0; r < rounds; r++ {
		d.restart()
		require.NoError(t, crdt.MarkSnapshotRowsStale(d.ctx, d.db, ucSpaceId, append(slices.Clone(types), objs...)))
		start := time.Now()
		done := make(chan struct{})
		var typesTook time.Duration
		go func() {
			defer close(done)
			for _, id := range types {
				_, _ = d.st.Get(d.ctx, id)
			}
			typesTook = time.Since(start)
			for _, id := range objs {
				_, _ = d.st.Get(d.ctx, id)
			}
		}()
		order := slices.Clone(objs)
		rand.New(rand.NewSource(int64(r))).Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		for _, id := range order {
			d.get(id)
		}
		<-done
		d.drain()
		d.drain()
		lost := 0
		for _, o := range objs {
			if d.rawRow(o).GetString(objType[o], ucPropS) != "t" {
				lost++
			}
		}
		t.Logf("round %d: %d of %d objects lost the value; types took %v, all %v", r, lost, len(objs), typesTook, time.Since(start))
		total += lost
	}
	assert.Zero(t, total)
}

// What a local write sees between the drops: a write is validated against the
// properties and stamped with the latest shortId.
func TestReview05_LocalStampDuringWipe(t *testing.T) {
	d := newUCDev(t, "d", nil)
	tr, df := ucTypeRow(ucTypeId), ucPropDef(ucPropS, "ps", "")
	tr.ChangeId, tr.Timestamp = ucTypeId+"/type", 1_700_000_001
	df.ChangeId, df.Timestamp = ucTypeId+"/def", 1_700_000_002
	d.deliver(ucStep{tree: ucTypeId, ch: tr})
	d.deliver(ucStep{tree: ucTypeId, ch: df})
	bad := 0
	d.st.db = &rvHookDB{DB: d.st.db, before: func(name string) {
		if d.st.gaps == nil || !d.st.gaps.Has(ucTypeId) || !strings.HasPrefix(name, ucTypeId+"_") {
			return
		}
		_, known := d.st.reg.PropsOf(ucTypeId)
		short, _ := d.st.reg.LatestShortId(context.Background(), ucTypeId)
		if known && short == "" {
			bad++
		}
	}}
	d.reindex(ucTypeId)
	t.Logf("value moments with properties known and no shortId: %d", bad)
	require.Zero(t, bad)
}
