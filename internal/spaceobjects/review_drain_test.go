package spaceobjects

import (
	"context"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
)

type rvDB struct {
	anystore.DB
	afterDrop func(name string)
}

type rvColl struct {
	anystore.Collection
	name string
	db   *rvDB
}

func (h *rvDB) OpenCollection(ctx context.Context, name string) (anystore.Collection, error) {
	c, err := h.DB.OpenCollection(ctx, name)
	if err != nil {
		return nil, err
	}
	return &rvColl{Collection: c, name: name, db: h}, nil
}

func (c *rvColl) Drop(ctx context.Context) error {
	err := c.Collection.Drop(ctx)
	if err == nil {
		c.db.afterDrop(c.name)
	}
	return err
}

// A drain pass collected a parked create whose definition is here and waits for the object's
// tree lock. A rebuild of the type drops <type>_<at>, and then the pass goes on.
func rvDrain(t *testing.T, at string) {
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
	d.deliver(create)
	require.Len(t, countDetached(t, d.ctx, d.st), 1)
	tree := d.sp.tree(obj)
	tree.Lock()
	d.deliver(def) // wakes the drainer
	time.Sleep(3 * time.Second)
	require.Len(t, countDetached(t, d.ctx, d.st), 1)
	fired := false
	if at != "" {
		var order []string
		d.st.db = &rvDB{DB: d.st.db, afterDrop: func(name string) {
			order = append(order, name)
			if name != ucTypeId+"_"+at || fired {
				return
			}
			fired = true
			_, propsHere := d.st.reg.PropsOf(ucTypeId)
			known, kerr := d.st.reg.KnownShortId(context.Background(), ucTypeId, crdt.DeriveRecordId(def.ch.ChangeId))
			t.Logf("dropped so far %v: properties here=%v, short id known=%v err=%v", order, propsHere, known, kerr)
			tree.Unlock()
			for i := 0; i < 1000 && len(countDetached(t, d.ctx, d.st)) > 0; i++ {
				time.Sleep(10 * time.Millisecond)
			}
		}}
		d.reindex(ucTypeId)
		require.True(t, fired)
	} else {
		tree.Unlock()
	}
	d.drain()
	d.drain()
	got := d.rawRow(obj).GetString(ucTypeId, ucPropS)
	t.Logf("value=%q parked=%d rejected=[%s]", got, len(countDetached(t, d.ctx, d.st)), d.rejKeys(obj))
	require.Equal(t, "t", got)
}

func TestReview05_DrainNoWipeControl(t *testing.T)  { rvDrain(t, "") }
func TestReview05_DrainBetweenDrops(t *testing.T)   { rvDrain(t, "properties") }
func TestReview05_DrainAfterBothDrops(t *testing.T) { rvDrain(t, "shortIds") }

// Control: the change arrives (through the gate) after both drops; it must park and come out whole.
func TestReview05_ArrivalAfterBothDropsControl(t *testing.T) { rvArrive(t, "shortIds") }
func TestReview05_ArrivalBetweenDrops(t *testing.T)          { rvArrive(t, "properties") }

func rvArrive(t *testing.T, at string) {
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
	fired := false
	d.st.db = &rvDB{DB: d.st.db, afterDrop: func(name string) {
		if name != ucTypeId+"_"+at || fired {
			return
		}
		fired = true
		d.deliver(create)
		t.Logf("arrived after drop of %s: parked=%d", at, len(countDetached(t, d.ctx, d.st)))
	}}
	d.reindex(ucTypeId)
	require.True(t, fired)
	d.drain()
	d.drain()
	got := d.rawRow(obj).GetString(ucTypeId, ucPropS)
	t.Logf("value=%q parked=%d rejected=[%s]", got, len(countDetached(t, d.ctx, d.st)), d.rejKeys(obj))
	require.Equal(t, "t", got)
}
